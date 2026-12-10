import { PrismaClient } from '@prisma/client';
import pg from 'pg';
import { PrismaPg } from '@prisma/adapter-pg';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const adapter = new PrismaPg(pool);
const prisma = new PrismaClient({ adapter });

const TIME_ZONE = 'Asia/Manila';
const MAX_REPORT_ROWS = 10000;
const ACTIVE_STATUSES = [
  'SCHEDULED',
  'BOARDING',
  'DEPARTING',
  'DEPARTED',
  'ARRIVING',
  'DELAYED',
  'QUEUED',
];

class HttpError extends Error {
  constructor(statusCode, message) {
    super(message);
    this.statusCode = statusCode;
  }
}

function manilaDateString(date = new Date()) {
  return new Intl.DateTimeFormat('en-CA', {
    timeZone: TIME_ZONE,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).format(date);
}

function dateBoundary(value, addDay = false) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(String(value ?? ''))) {
    throw new HttpError(400, 'Dates must use YYYY-MM-DD format.');
  }

  const [year, month, day] = value.split('-').map(Number);
  const check = new Date(Date.UTC(year, month - 1, day));
  if (
    check.getUTCFullYear() !== year ||
    check.getUTCMonth() !== month - 1 ||
    check.getUTCDate() !== day
  ) {
    throw new HttpError(400, 'A report date is invalid.');
  }

  // Philippine local midnight is 16:00 UTC on the previous date.
  const utc = Date.UTC(year, month - 1, day + (addDay ? 1 : 0)) - 8 * 60 * 60 * 1000;
  return new Date(utc);
}

function safeNumber(value) {
  return Number.isFinite(value) ? value : 0;
}

function average(values) {
  if (!values.length) return null;
  return values.reduce((sum, value) => sum + value, 0) / values.length;
}

function cooperativeOfTrip(trip) {
  return trip.van?.cooperative ?? trip.queueCooperative ?? null;
}

function attendanceCooperative(record) {
  return record.van?.cooperative ?? record.trip?.queueCooperative ?? null;
}

function matchesCooperative(record, cooperativeId) {
  if (!cooperativeId) return true;
  return (
    record.cooperativeId === cooperativeId ||
    record.van?.cooperativeId === cooperativeId ||
    record.trip?.queueCooperativeId === cooperativeId ||
    record.van?.cooperative?.id === cooperativeId ||
    record.trip?.queueCooperative?.id === cooperativeId
  );
}

function makeDailyRows(startDate, endDate, trips, attendance) {
  const rows = new Map();
  const cursor = new Date(`${startDate}T00:00:00+08:00`);
  const end = new Date(`${endDate}T00:00:00+08:00`);

  for (let date = new Date(cursor); date <= end; date.setUTCDate(date.getUTCDate() + 1)) {
    const key = new Intl.DateTimeFormat('en-CA', {
      timeZone: TIME_ZONE,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
    }).format(date);
    rows.set(key, { date: key, trips: 0, completed: 0, cancelled: 0, attendance: 0 });
  }

  const dayKey = (value) => manilaDateString(new Date(value));
  for (const trip of trips) {
    const key = dayKey(trip.scheduledTime);
    const row = rows.get(key);
    if (!row) continue;
    row.trips += 1;
    if (trip.status === 'COMPLETED') row.completed += 1;
    if (trip.status === 'CANCELLED') row.cancelled += 1;
  }

  for (const record of attendance) {
    const key = dayKey(record.checkInAt);
    const row = rows.get(key);
    if (row) row.attendance += 1;
  }

  return Array.from(rows.values());
}

export const getOperationalReports = async (req, res) => {
  try {
    const today = manilaDateString();
    const endDate = String(req.query.endDate || today);
    const startDate = String(
      req.query.startDate ||
      manilaDateString(new Date(dateBoundary(today).getTime() - 29 * 24 * 60 * 60 * 1000)),
    );
    const cooperativeId = req.query.cooperativeId
      ? String(req.query.cooperativeId)
      : null;

    const gte = dateBoundary(startDate);
    const lt = dateBoundary(endDate, true);
    if (gte >= lt) {
      throw new HttpError(400, 'startDate must be on or before endDate.');
    }

    const [
      tripRows,
      vanRows,
      driverRows,
      qrAttendanceRows,
      importedAttendanceRows,
      cooperativeRows,
      totalTripCount,
      totalQrAttendanceCount,
      totalImportedAttendanceCount,
    ] = await Promise.all([
      prisma.trip.findMany({
        where: { scheduledTime: { gte, lt } },
        orderBy: { scheduledTime: 'desc' },
        take: MAX_REPORT_ROWS + 1,
        select: {
          id: true,
          status: true,
          direction: true,
          scheduledTime: true,
          actualDeparture: true,
          actualArrival: true,
          availableSeats: true,
          totalSeats: true,
          route: { select: { name: true, origin: true, destination: true } },
          van: {
            select: {
              id: true,
              plateNumber: true,
              capacity: true,
              cooperativeId: true,
              cooperative: { select: { id: true, name: true } },
            },
          },
          driver: { select: { id: true, name: true } },
          queueCooperative: { select: { id: true, name: true } },
        },
      }),
      prisma.van.findMany({
        orderBy: { plateNumber: 'asc' },
        select: {
          id: true,
          plateNumber: true,
          capacity: true,
          status: true,
          cooperativeId: true,
          cooperative: { select: { id: true, name: true } },
        },
      }),
      prisma.user.findMany({
        where: { role: 'DRIVER' },
        select: {
          id: true,
          name: true,
          isActive: true,
          approvalStatus: true,
          assignedVan: {
            select: {
              cooperativeId: true,
              cooperative: { select: { id: true, name: true } },
            },
          },
        },
      }),
      prisma.attendance.findMany({
        where: { checkInAt: { gte, lt } },
        orderBy: { checkInAt: 'desc' },
        take: MAX_REPORT_ROWS + 1,
        select: {
          id: true,
          tripId: true,
          checkInAt: true,
          checkOutAt: true,
          van: {
            select: {
              id: true,
              plateNumber: true,
              cooperativeId: true,
              cooperative: { select: { id: true, name: true } },
            },
          },
          trip: {
            select: {
              driver: { select: { name: true } },
              queueCooperative: { select: { id: true, name: true } },
            },
          },
          scannedBy: { select: { name: true } },
        },
      }),
      prisma.importedAttendance.findMany({
        where: { checkInAt: { gte, lt } },
        orderBy: { checkInAt: 'desc' },
        take: MAX_REPORT_ROWS + 1,
        select: {
          id: true,
          vanPlate: true,
          driverName: true,
          cooperativeId: true,
          cooperativeName: true,
          checkInAt: true,
          checkOutAt: true,
          notes: true,
          cooperative: { select: { id: true, name: true } },
        },
      }),
      prisma.cooperative.findMany({
        orderBy: { name: 'asc' },
        select: { id: true, name: true, isActive: true },
      }),
      prisma.trip.count({ where: { scheduledTime: { gte, lt } } }),
      prisma.attendance.count({ where: { checkInAt: { gte, lt } } }),
      prisma.importedAttendance.count({ where: { checkInAt: { gte, lt } } }),
    ]);

    const tripsTruncated = tripRows.length > MAX_REPORT_ROWS;
    const qrTruncated = qrAttendanceRows.length > MAX_REPORT_ROWS;
    const importedTruncated = importedAttendanceRows.length > MAX_REPORT_ROWS;

    let trips = tripRows.slice(0, MAX_REPORT_ROWS);
    let vans = vanRows;
    let drivers = driverRows;
    let qrAttendance = qrAttendanceRows.slice(0, MAX_REPORT_ROWS);
    let importedAttendance = importedAttendanceRows.slice(0, MAX_REPORT_ROWS);

    if (cooperativeId) {
      trips = trips.filter((trip) => {
        const cooperative = cooperativeOfTrip(trip);
        return trip.van?.cooperativeId === cooperativeId || cooperative?.id === cooperativeId;
      });
      vans = vans.filter((van) => van.cooperativeId === cooperativeId);
      drivers = drivers.filter((driver) => driver.assignedVan?.cooperativeId === cooperativeId);
      qrAttendance = qrAttendance.filter((row) => matchesCooperative(row, cooperativeId));
      importedAttendance = importedAttendance.filter((row) => matchesCooperative(row, cooperativeId));
    }

    const completedTrips = trips.filter((trip) => trip.status === 'COMPLETED');
    const cancelledTrips = trips.filter((trip) => trip.status === 'CANCELLED');
    const activeTrips = trips.filter((trip) => ACTIVE_STATUSES.includes(trip.status));
    const outboundTrips = trips.filter((trip) => trip.direction === 'OUTBOUND');
    const returnTrips = trips.filter((trip) => trip.direction === 'RETURN');
    const delayedTrips = trips.filter((trip) => trip.status === 'DELAYED');

    const allAttendance = [
      ...qrAttendance.map((row) => ({
        id: row.id,
        source: 'QR',
        tripId: row.tripId,
        vanPlate: row.van?.plateNumber ?? '',
        driverName: row.trip?.driver?.name ?? '',
        cooperativeId: attendanceCooperative(row)?.id ?? row.van?.cooperativeId ?? null,
        cooperativeName: attendanceCooperative(row)?.name ?? 'Unassigned cooperative',
        checkInAt: row.checkInAt,
        checkOutAt: row.checkOutAt,
        notes: '',
        recordedBy: row.scannedBy?.name ?? '',
      })),
      ...importedAttendance.map((row) => ({
        id: row.id,
        source: 'CSV',
        tripId: null,
        vanPlate: row.vanPlate,
        driverName: row.driverName ?? '',
        cooperativeId: row.cooperativeId,
        cooperativeName: row.cooperative?.name ?? row.cooperativeName,
        checkInAt: row.checkInAt,
        checkOutAt: row.checkOutAt,
        notes: row.notes ?? '',
        recordedBy: '',
      })),
    ].sort((a, b) => new Date(b.checkInAt) - new Date(a.checkInAt));

    const checkedOutAttendance = allAttendance.filter((row) => row.checkOutAt);
    const pendingCheckoutAttendance = allAttendance.filter((row) => !row.checkOutAt);
    const durations = checkedOutAttendance
      .map((row) => (new Date(row.checkOutAt) - new Date(row.checkInAt)) / 60000)
      .filter((minutes) => Number.isFinite(minutes) && minutes >= 0);

    const totalSeats = trips.reduce(
      (sum, trip) => sum + Math.max(0, safeNumber(trip.totalSeats ?? trip.van?.capacity)),
      0,
    );
    const availableSeats = trips.reduce(
      (sum, trip) => sum + Math.max(0, safeNumber(trip.availableSeats ?? trip.totalSeats ?? trip.van?.capacity)),
      0,
    );

    const cooperativeMap = new Map();
    const ensureCooperative = (id, name) => {
      const key = id || `name:${name || 'Unassigned'}`;
      if (!cooperativeMap.has(key)) {
        cooperativeMap.set(key, {
          cooperativeId: id ?? null,
          cooperativeName: name || 'Unassigned cooperative',
          vans: 0,
          drivers: 0,
          trips: 0,
          completedTrips: 0,
          activeTrips: 0,
          cancelledTrips: 0,
          outboundTrips: 0,
          returnTrips: 0,
          qrAttendance: 0,
          importedAttendance: 0,
          checkedOut: 0,
          pendingCheckouts: 0,
          totalSeats: 0,
          availableSeats: 0,
        });
      }
      return cooperativeMap.get(key);
    };

    for (const coop of cooperativeRows) ensureCooperative(coop.id, coop.name);
    for (const van of vans) {
      const item = ensureCooperative(van.cooperativeId, van.cooperative?.name);
      item.vans += 1;
    }
    for (const driver of drivers) {
      const coop = driver.assignedVan?.cooperative;
      const item = ensureCooperative(coop?.id ?? driver.assignedVan?.cooperativeId, coop?.name);
      item.drivers += 1;
    }
    for (const trip of trips) {
      const coop = cooperativeOfTrip(trip);
      const item = ensureCooperative(coop?.id ?? trip.van?.cooperativeId, coop?.name);
      item.trips += 1;
      if (trip.status === 'COMPLETED') item.completedTrips += 1;
      if (ACTIVE_STATUSES.includes(trip.status)) item.activeTrips += 1;
      if (trip.status === 'CANCELLED') item.cancelledTrips += 1;
      if (trip.direction === 'OUTBOUND') item.outboundTrips += 1;
      if (trip.direction === 'RETURN') item.returnTrips += 1;
      item.totalSeats += Math.max(0, safeNumber(trip.totalSeats ?? trip.van?.capacity));
      item.availableSeats += Math.max(0, safeNumber(trip.availableSeats ?? trip.totalSeats ?? trip.van?.capacity));
    }
    for (const row of allAttendance) {
      const item = ensureCooperative(row.cooperativeId, row.cooperativeName);
      if (row.source === 'QR') item.qrAttendance += 1;
      else item.importedAttendance += 1;
      if (row.checkOutAt) item.checkedOut += 1;
      else item.pendingCheckouts += 1;
    }

    const cooperativeBreakdown = Array.from(cooperativeMap.values())
      .filter((item) => !cooperativeId || item.cooperativeId === cooperativeId)
      .sort((a, b) => b.trips - a.trips || a.cooperativeName.localeCompare(b.cooperativeName));

    const summary = {
      totalTrips: cooperativeId ? trips.length : totalTripCount,
      completedTrips: completedTrips.length,
      activeTrips: activeTrips.length,
      cancelledTrips: cancelledTrips.length,
      delayedTrips: delayedTrips.length,
      outboundTrips: outboundTrips.length,
      returnTrips: returnTrips.length,
      registeredVans: vans.length,
      idleVans: vans.filter((van) => van.status === 'IDLE').length,
      onTripVans: vans.filter((van) => van.status === 'ON_TRIP').length,
      maintenanceVans: vans.filter((van) => van.status === 'MAINTENANCE').length,
      totalDrivers: drivers.length,
      activeDrivers: drivers.filter((driver) => driver.isActive && driver.approvalStatus === 'APPROVED').length,
      pendingDrivers: drivers.filter((driver) => driver.approvalStatus === 'PENDING').length,
      rejectedDrivers: drivers.filter((driver) => driver.approvalStatus === 'REJECTED').length,
      totalSeats,
      availableSeats,
      usedSeatSlots: Math.max(0, totalSeats - availableSeats),
      totalAttendance: cooperativeId ? allAttendance.length : totalQrAttendanceCount + totalImportedAttendanceCount,
      qrAttendance: qrAttendance.length,
      importedAttendance: importedAttendance.length,
      checkedOut: checkedOutAttendance.length,
      pendingCheckouts: pendingCheckoutAttendance.length,
      averageTerminalMinutes: average(durations),
    };

    return res.status(200).json({
      period: { startDate, endDate, timeZone: TIME_ZONE },
      filters: { cooperativeId },
      summary,
      cooperatives: cooperativeRows,
      cooperativeBreakdown,
      daily: makeDailyRows(startDate, endDate, trips, allAttendance),
      trips: trips.map((trip) => ({
        id: trip.id,
        status: trip.status,
        direction: trip.direction,
        scheduledTime: trip.scheduledTime,
        actualDeparture: trip.actualDeparture,
        actualArrival: trip.actualArrival,
        route: trip.route,
        van: trip.van,
        driver: trip.driver,
        queueCooperative: trip.queueCooperative,
        totalSeats: trip.totalSeats ?? trip.van?.capacity ?? null,
        availableSeats: trip.availableSeats ?? trip.totalSeats ?? trip.van?.capacity ?? null,
      })),
      attendance: allAttendance,
      limits: {
        maxRowsPerSource: MAX_REPORT_ROWS,
        tripsTruncated: tripsTruncated,
        qrAttendanceTruncated: qrTruncated,
        importedAttendanceTruncated: importedTruncated,
        note: 'Very large date ranges are capped at 10,000 rows per data source. Refine the date range for complete detail exports.',
      },
    });
  } catch (error) {
    if (error instanceof HttpError) {
      return res.status(error.statusCode).json({ error: error.message });
    }
    console.error('[getOperationalReports]', error);
    return res.status(500).json({ error: 'Failed to generate operational reports.' });
  }
};
