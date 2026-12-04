import { PrismaClient } from '@prisma/client';
import pg from 'pg';
import { PrismaPg } from '@prisma/adapter-pg';
import { createHash, randomUUID } from 'node:crypto';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const adapter = new PrismaPg(pool);
const prisma = new PrismaClient({ adapter });

const MAX_IMPORT_ROWS = 5000;

class HttpError extends Error {
  constructor(statusCode, message) {
    super(message);
    this.statusCode = statusCode;
  }
}

function parseDateBoundary(value, endOfDay = false) {
  if (!value) return null;
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) {
    throw new HttpError(400, 'Dates must use YYYY-MM-DD format.');
  }
  const date = new Date(`${value}T00:00:00.000Z`);
  if (Number.isNaN(date.getTime())) throw new HttpError(400, 'A date filter is invalid.');
  if (endOfDay) date.setUTCDate(date.getUTCDate() + 1);
  return date;
}

function buildDateFilter(startDate, endDate) {
  const gte = parseDateBoundary(startDate);
  const lt = parseDateBoundary(endDate, true);
  if (gte && lt && gte >= lt) throw new HttpError(400, 'startDate must be on or before endDate.');
  return gte || lt ? { ...(gte ? { gte } : {}), ...(lt ? { lt } : {}) } : undefined;
}

function parseCsv(text) {
  const source = text.replace(/^\uFEFF/, '');
  const rows = [];
  let row = [];
  let field = '';
  let quoted = false;

  for (let index = 0; index < source.length; index += 1) {
    const char = source[index];
    if (quoted) {
      if (char === '"') {
        if (source[index + 1] === '"') {
          field += '"';
          index += 1;
        } else {
          quoted = false;
        }
      } else {
        field += char;
      }
      continue;
    }
    if (char === '"' && field.length === 0) {
      quoted = true;
    } else if (char === ',') {
      row.push(field);
      field = '';
    } else if (char === '\n') {
      row.push(field.replace(/\r$/, ''));
      if (row.some((cell) => cell.trim() !== '')) rows.push(row);
      row = [];
      field = '';
    } else {
      field += char;
    }
  }
  if (quoted) throw new HttpError(400, 'The CSV contains an unclosed quoted field.');
  if (field.length || row.length) {
    row.push(field.replace(/\r$/, ''));
    if (row.some((cell) => cell.trim() !== '')) rows.push(row);
  }
  return rows;
}

function parseTimezoneDate(value, fieldName, required = false) {
  const trimmed = String(value ?? '').trim();
  if (!trimmed) {
    if (required) throw new Error(`${fieldName} is required.`);
    return null;
  }
  // Require an explicit timezone designator. Bare local timestamps are
  // ambiguous and can shift when imported from another device/timezone.
  if (!/(Z|[+-]\d{2}:\d{2})$/i.test(trimmed)) {
    throw new Error(`${fieldName} must be ISO-8601 with a timezone, for example 2026-05-20T08:30:00+08:00.`);
  }
  const date = new Date(trimmed);
  if (Number.isNaN(date.getTime())) throw new Error(`${fieldName} is not a valid date/time.`);
  return date;
}

function makeImportKey({ vanPlate, cooperativeName, checkInAt }) {
  const normalized = [
    vanPlate.toUpperCase().replace(/\s+/g, ''),
    cooperativeName.trim().toLowerCase(),
    checkInAt.toISOString(),
  ].join('|');
  return createHash('sha256').update(normalized).digest('hex');
}

function normalizeQrRecord(record) {
  const cooperative = record.trip?.queueCooperative ?? record.van?.cooperative ?? null;
  return {
    id: record.id,
    source: 'QR',
    tripId: record.tripId,
    vanPlate: record.van?.plateNumber ?? '',
    driverName: record.trip?.driver?.name ?? '',
    cooperativeId: cooperative?.id ?? record.van?.cooperativeId ?? null,
    cooperativeName: cooperative?.name ?? 'Unknown cooperative',
    checkInAt: record.checkInAt,
    checkOutAt: record.checkOutAt,
    notes: null,
    recordedBy: record.scannedBy ? { id: record.scannedBy.id, name: record.scannedBy.name } : null,
  };
}

function normalizeImportedRecord(record) {
  return {
    id: record.id,
    source: 'CSV',
    tripId: null,
    vanPlate: record.vanPlate,
    driverName: record.driverName ?? '',
    cooperativeId: record.cooperativeId ?? null,
    cooperativeName: record.cooperativeName,
    checkInAt: record.checkInAt,
    checkOutAt: record.checkOutAt,
    notes: record.notes,
    recordedBy: record.importedBy ? { id: record.importedBy.id, name: record.importedBy.name } : null,
  };
}

function sendError(res, error, context) {
  if (error instanceof HttpError) return res.status(error.statusCode).json({ error: error.message });
  console.error(`[${context}]`, error);
  return res.status(500).json({ error: 'Attendance request failed.' });
}

// GET /api/attendance?startDate=YYYY-MM-DD&endDate=YYYY-MM-DD
//   &cooperativeId=...&search=...&source=QR|CSV|ALL&page=1&pageSize=50
export const getAttendance = async (req, res) => {
  try {
    const {
      startDate,
      endDate,
      cooperativeId,
      search: rawSearch,
      source: rawSource = 'ALL',
      page: rawPage = '1',
      pageSize: rawPageSize = '50',
    } = req.query;
    const source = String(rawSource).toUpperCase();
    if (!['ALL', 'QR', 'CSV'].includes(source)) {
      throw new HttpError(400, 'source must be ALL, QR, or CSV.');
    }
    const page = Math.max(1, Number.parseInt(rawPage, 10) || 1);
    const pageSize = Math.min(200, Math.max(1, Number.parseInt(rawPageSize, 10) || 50));
    const take = page * pageSize;
    const dateFilter = buildDateFilter(startDate, endDate);
    const search = String(rawSearch ?? '').trim();

    const qrAnd = [];
    if (cooperativeId) {
      qrAnd.push({
        OR: [
          { trip: { is: { queueCooperativeId: String(cooperativeId) } } },
          { van: { is: { cooperativeId: String(cooperativeId) } } },
        ],
      });
    }
    if (search) {
      qrAnd.push({
        OR: [
          { van: { is: { plateNumber: { contains: search, mode: 'insensitive' } } } },
          { trip: { is: { driver: { is: { name: { contains: search, mode: 'insensitive' } } } } } },
        ],
      });
    }
    const qrWhere = {
      ...(dateFilter ? { checkInAt: dateFilter } : {}),
      ...(qrAnd.length ? { AND: qrAnd } : {}),
    };

    const csvAnd = [];
    if (cooperativeId) csvAnd.push({ cooperativeId: String(cooperativeId) });
    if (search) {
      csvAnd.push({
        OR: [
          { vanPlate: { contains: search, mode: 'insensitive' } },
          { driverName: { contains: search, mode: 'insensitive' } },
          { cooperativeName: { contains: search, mode: 'insensitive' } },
        ],
      });
    }
    const csvWhere = {
      ...(dateFilter ? { checkInAt: dateFilter } : {}),
      ...(csvAnd.length ? { AND: csvAnd } : {}),
    };

    const includeQr = {
      van: { include: { cooperative: true } },
      trip: {
        include: {
          driver: { select: { id: true, name: true } },
          queueCooperative: true,
        },
      },
      scannedBy: { select: { id: true, name: true } },
    };
    const includeCsv = { importedBy: { select: { id: true, name: true } } };

    const [qrRecords, qrCount, csvRecords, csvCount] = await Promise.all([
      source !== 'CSV'
        ? prisma.attendance.findMany({ where: qrWhere, include: includeQr, orderBy: { checkInAt: 'desc' }, take })
        : Promise.resolve([]),
      source !== 'CSV' ? prisma.attendance.count({ where: qrWhere }) : Promise.resolve(0),
      source !== 'QR'
        ? prisma.importedAttendance.findMany({ where: csvWhere, include: includeCsv, orderBy: { checkInAt: 'desc' }, take })
        : Promise.resolve([]),
      source !== 'QR' ? prisma.importedAttendance.count({ where: csvWhere }) : Promise.resolve(0),
    ]);

    const records = [
      ...qrRecords.map(normalizeQrRecord),
      ...csvRecords.map(normalizeImportedRecord),
    ].sort((a, b) => new Date(b.checkInAt).getTime() - new Date(a.checkInAt).getTime());

    const total = qrCount + csvCount;
    const offset = (page - 1) * pageSize;
    return res.status(200).json({
      records: records.slice(offset, offset + pageSize),
      pagination: {
        page,
        pageSize,
        total,
        totalPages: Math.ceil(total / pageSize),
      },
      filters: { startDate: startDate ?? null, endDate: endDate ?? null, cooperativeId: cooperativeId ?? null, source, search },
    });
  } catch (error) {
    return sendError(res, error, 'getAttendance');
  }
};

// POST /api/attendance/import
// JSON body: { csvText: "vanPlate,driverName,...\\n..." }
// Historical imports are stored in ImportedAttendance only. They never create
// Trips, QR Attendance rows, QueueEntries, or status history.
export const importAttendanceCsv = async (req, res) => {
  try {
    const csvText = req.body?.csvText ?? req.body?.csv;
    if (typeof csvText !== 'string' || !csvText.trim()) {
      throw new HttpError(400, 'Send the CSV contents in a JSON property named csvText.');
    }
    if (csvText.length > 2_000_000) throw new HttpError(413, 'CSV file is too large. Maximum size is 2 MB.');

    const rows = parseCsv(csvText);
    if (rows.length < 2) throw new HttpError(400, 'The CSV must include a header row and at least one attendance row.');
    if (rows.length - 1 > MAX_IMPORT_ROWS) {
      throw new HttpError(413, `A maximum of ${MAX_IMPORT_ROWS} attendance rows may be imported at once.`);
    }

    const headers = rows[0].map((header) => header.trim());
    const headerIndex = new Map(headers.map((header, index) => [header.toLowerCase(), index]));
    const requiredHeaders = ['vanPlate', 'cooperativeName', 'checkInAt'];
    const missing = requiredHeaders.filter((header) => !headerIndex.has(header.toLowerCase()));
    if (missing.length) throw new HttpError(400, `Missing required CSV columns: ${missing.join(', ')}.`);

    const cooperatives = await prisma.cooperative.findMany({ select: { id: true, name: true } });
    const cooperativeByName = new Map(cooperatives.map((item) => [item.name.trim().toLowerCase(), item]));
    const batchId = randomUUID();
    const seenKeys = new Set();
    const validRows = [];
    const errors = [];
    const duplicateRows = [];

    const cell = (row, name) => {
      const index = headerIndex.get(name.toLowerCase());
      return index === undefined ? '' : String(row[index] ?? '').trim();
    };

    for (let index = 1; index < rows.length; index += 1) {
      const rowNumber = index + 1;
      const row = rows[index];
      try {
        const vanPlate = cell(row, 'vanPlate');
        const cooperativeName = cell(row, 'cooperativeName');
        const driverName = cell(row, 'driverName') || null;
        const notes = cell(row, 'notes') || null;
        if (!vanPlate) throw new Error('vanPlate is required.');
        if (!cooperativeName) throw new Error('cooperativeName is required.');
        if (vanPlate.length > 30) throw new Error('vanPlate must be 30 characters or fewer.');
        if (cooperativeName.length > 120) throw new Error('cooperativeName must be 120 characters or fewer.');
        if (driverName && driverName.length > 120) throw new Error('driverName must be 120 characters or fewer.');
        if (notes && notes.length > 1000) throw new Error('notes must be 1000 characters or fewer.');

        const checkInAt = parseTimezoneDate(cell(row, 'checkInAt'), 'checkInAt', true);
        const checkOutAt = parseTimezoneDate(cell(row, 'checkOutAt'), 'checkOutAt', false);
        if (checkOutAt && checkOutAt < checkInAt) throw new Error('checkOutAt cannot be earlier than checkInAt.');

        const normalizedPlate = vanPlate.toUpperCase().replace(/\s+/g, ' ');
        const cooperative = cooperativeByName.get(cooperativeName.toLowerCase()) ?? null;
        const importKey = makeImportKey({ vanPlate: normalizedPlate, cooperativeName, checkInAt });
        if (seenKeys.has(importKey)) {
          duplicateRows.push({ row: rowNumber, reason: 'Duplicate row in this CSV file.' });
          continue;
        }
        seenKeys.add(importKey);
        validRows.push({
          importKey,
          vanPlate: normalizedPlate,
          driverName,
          cooperativeId: cooperative?.id ?? null,
          cooperativeName,
          checkInAt,
          checkOutAt,
          notes,
          batchId,
          importedById: req.user.id,
        });
      } catch (error) {
        errors.push({ row: rowNumber, message: error.message });
      }
    }

    if (validRows.length === 0) {
      return res.status(200).json({
        message: 'No attendance rows were imported.',
        batchId,
        imported: 0,
        duplicates: duplicateRows.length,
        errors,
        duplicateRows,
      });
    }

    const insertResult = await prisma.importedAttendance.createMany({
      data: validRows,
      skipDuplicates: true,
    });
    const databaseDuplicates = validRows.length - insertResult.count;
    const duplicateCount = duplicateRows.length + databaseDuplicates;

    return res.status(200).json({
      message: 'Historical attendance import processed. Imported records do not change live trips or queues.',
      batchId,
      imported: insertResult.count,
      duplicates: duplicateCount,
      errors,
      duplicateRows,
      unmappedCooperatives: validRows
        .filter((row) => !row.cooperativeId)
        .map((row) => row.cooperativeName)
        .filter((name, index, all) => all.indexOf(name) === index),
    });
  } catch (error) {
    return sendError(res, error, 'importAttendanceCsv');
  }
};
