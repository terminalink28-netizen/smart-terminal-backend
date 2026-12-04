import { PrismaClient, Prisma } from '@prisma/client';
import pg from 'pg';
import { PrismaPg } from '@prisma/adapter-pg';
import { verifyVanQrToken, signVanQrToken } from '../utils/qr.util.js';
import {
  ingestLocation,
  getLiveLocation,
  clearTripLocation,
} from '../liveLocations.js';
import { getIo } from '../sockets/socket.js';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const adapter = new PrismaPg(pool);
const prisma = new PrismaClient({ adapter });

const VALID_TRANSITIONS = {
  BOARDING: ['DEPARTING', 'DELAYED', 'CANCELLED'],
  DEPARTING: ['DEPARTED', 'DELAYED', 'CANCELLED'],
  DEPARTED: ['DELAYED', 'COMPLETED'],
  ARRIVING: ['DELAYED', 'COMPLETED'], // legacy records only
  QUEUED: [], // queue changes are controlled by the dispatcher QR workflow
  DELAYED: ['BOARDING', 'DEPARTING', 'DEPARTED', 'COMPLETED', 'CANCELLED'],
  COMPLETED: [],
  CANCELLED: [],
};

const ACTIVE_STATUSES = [
  'BOARDING', 'DEPARTING', 'DEPARTED', 'ARRIVING', 'QUEUED', 'DELAYED',
];
const CHECK_IN_STATUSES = ['DEPARTED', 'ARRIVING'];
const TERMINAL_SLOT_STATUSES = ['BOARDING', 'DEPARTING', 'DELAYED'];
const TERMINAL_LIST_STATUSES = ['BOARDING', 'DEPARTING', 'QUEUED', 'DELAYED'];
const TRIP_INCLUDE = {
  driver: { select: { id: true, name: true, contactNumber: true, contactNumbers: true } },
  route: true,
  van: { include: { cooperative: true } },
  queueCooperative: true,
};
const TERMINAL_TRIP_INCLUDE = { ...TRIP_INCLUDE, queueEntry: true };
const MAX_TRIPS_PER_FIX = 10;
const MAX_BATCH_FIXES = 50;

class HttpError extends Error {
  constructor(statusCode, message) {
    super(message);
    this.statusCode = statusCode;
  }
}

function withVanQrToken(trip) {
  if (!trip?.van?.id) return trip;
  return { ...trip, van: { ...trip.van, qrToken: signVanQrToken(trip.van.id) } };
}

function emitFleetEvent(event, payload) {
  try {
    const io = getIo();
    if (io) io.emit(event, payload);
  } catch (error) {
    console.error(`[socket emit:${event}]`, error);
  }
}

function handleError(res, error, context, fallbackMessage = 'Internal server error.') {
  if (error instanceof HttpError) {
    return res.status(error.statusCode).json({ error: error.message });
  }
  console.error(`[${context}]`, error);
  return res.status(500).json({ error: fallbackMessage });
}

function assertDispatcher(req) {
  if (!['ADMIN', 'DISPATCHER'].includes(req.user?.role)) {
    throw new HttpError(403, 'Only a dispatcher or admin may scan terminal QR codes.');
  }
}

function broadcastStartTracking(trip) {
  try {
    const io = getIo();
    if (!io || !trip?.driverId) return;
    io.to(`driver:${trip.driverId}`).emit('start_tracking', {
      tripId: trip.id,
      status: trip.status,
      reason: 'Trip is boarding — start sharing your location.',
    });
  } catch (error) {
    console.error('[broadcastStartTracking]', error);
  }
}

function broadcastStopTracking(tripId, driverId) {
  try {
    const io = getIo();
    if (!io || !driverId) return;
    io.to(`driver:${driverId}`).emit('stop_tracking', { tripId });
  } catch (error) {
    console.error('[broadcastStopTracking]', error);
  }
}

// Advisory locks serialize same-driver starts, same-van QR scans, and updates
// to a cooperative's single boarding slot. $queryRaw is intentional: SELECT
// returns a row, whereas $executeRaw is for statements without result rows.
async function acquireAdvisoryLock(tx, key) {
  await tx.$queryRaw`SELECT pg_advisory_xact_lock(hashtext(${String(key)}))`;
}
async function lockDriver(tx, driverId) {
  await acquireAdvisoryLock(tx, `driver:${driverId}`);
}
async function lockVan(tx, vanId) {
  await acquireAdvisoryLock(tx, `van:${vanId}`);
}
async function lockQueue(tx, cooperativeId) {
  await acquireAdvisoryLock(tx, `queue:${cooperativeId}`);
}

async function assertNoDuplicateActiveTrip(tx, driverId, route) {
  const duplicate = await tx.trip.findFirst({
    where: {
      driverId,
      status: { in: ACTIVE_STATUSES },
      route: {
        OR: [
          { id: route.id },
          { origin: { equals: route.origin, mode: 'insensitive' } },
        ],
      },
    },
  });
  if (duplicate) {
    throw new HttpError(
      400,
      `You already have an active trip from ${route.origin}. Finish it first, or start one from a different municipality.`,
    );
  }
}

async function releaseVanIfFree(tx, vanId, finishedTripId) {
  const stillActive = await tx.trip.count({
    where: { vanId, id: { not: finishedTripId }, status: { in: ACTIVE_STATUSES } },
  });
  if (stillActive === 0) {
    await tx.van.update({ where: { id: vanId }, data: { status: 'IDLE' } });
  }
}

const laneIdOf = (trip) => trip.queueCooperativeId ?? trip.van?.cooperativeId ?? null;

function queueEntryTime(trip) {
  return trip.queueEntry?.queuedAt ?? trip.actualArrival ?? trip.scheduledTime ?? new Date(0);
}

// Called only while holding the cooperative queue advisory lock. QueueEntry
// timestamps, not client-provided data or arrival sorting in the browser,
// define FIFO order. The legacy fallback handles pre-migration queued trips.
async function promoteNextQueuedTrip(tx, cooperativeId, recordedById = null) {
  if (!cooperativeId) return null;

  const occupied = await tx.trip.findFirst({
    where: {
      direction: 'RETURN',
      status: { in: TERMINAL_SLOT_STATUSES },
      OR: [
        { queueCooperativeId: cooperativeId },
        { queueCooperativeId: null, van: { is: { cooperativeId } } },
      ],
    },
    select: { id: true },
  });
  if (occupied) return null;

  const waiting = await tx.trip.findMany({
    where: {
      direction: 'RETURN',
      status: 'QUEUED',
      OR: [
        { queueCooperativeId: cooperativeId },
        { queueCooperativeId: null, van: { is: { cooperativeId } } },
      ],
    },
    include: { ...TRIP_INCLUDE, queueEntry: true },
  });

  const eligible = waiting
    // Old queue rows created before QueueEntry was used are retained in FIFO
    // by their persisted actualArrival timestamp and receive a QueueEntry when
    // they are promoted.
    .filter((trip) => !trip.queueEntry || (!trip.queueEntry.departedAt && !trip.queueEntry.cancelledAt))
    .sort((a, b) => {
      const timeDiff = new Date(queueEntryTime(a)).getTime() - new Date(queueEntryTime(b)).getTime();
      if (timeDiff !== 0) return timeDiff;
      const aNumber = a.queueEntry?.queueNumber == null ? 0n : BigInt(a.queueEntry.queueNumber);
      const bNumber = b.queueEntry?.queueNumber == null ? 0n : BigInt(b.queueEntry.queueNumber);
      return aNumber < bNumber ? -1 : aNumber > bNumber ? 1 : a.id.localeCompare(b.id);
    });

  const next = eligible[0];
  if (!next) return null;

  if (!next.queueEntry) {
    await tx.queueEntry.create({
      data: {
        tripId: next.id,
        cooperativeId,
        queuedAt: next.actualArrival ?? next.scheduledTime ?? new Date(),
      },
    });
  }

  const promoted = await tx.trip.update({
    where: { id: next.id },
    data: { status: 'BOARDING', queueCooperativeId: cooperativeId },
    include: TRIP_INCLUDE,
  });
  await tx.tripStatusHistory.create({
    data: { tripId: next.id, status: 'BOARDING', ...(recordedById ? { recordedById } : {}) },
  });
  return promoted;
}

// ─── Dispatcher terminal view ────────────────────────────────────────────────
export const getTerminalVans = async (req, res) => {
  try {
    const [terminalTrips, cooperatives] = await Promise.all([
      prisma.trip.findMany({
        where: {
          direction: 'RETURN',
          status: { in: TERMINAL_LIST_STATUSES },
        },
        include: TERMINAL_TRIP_INCLUDE,
        orderBy: [{ actualArrival: 'asc' }, { scheduledTime: 'asc' }],
      }),
      prisma.cooperative.findMany({ orderBy: { name: 'asc' } }),
    ]);

    const laneMap = new Map();
    const ensureLane = (id, name) => {
      const key = id ?? 'unassigned';
      if (!laneMap.has(key)) {
        laneMap.set(key, {
          cooperativeId: id ?? null,
          cooperativeName: name ?? 'Unassigned cooperative',
          departing: [],
          boarding: [],
          queued: [],
          delayed: [],
        });
      }
      return laneMap.get(key);
    };
    for (const cooperative of cooperatives) ensureLane(cooperative.id, cooperative.name);

    const toEntry = (trip) => ({
      vanId: trip.van?.id ?? null,
      plateNumber: trip.van?.plateNumber ?? 'Unknown van',
      capacity: trip.van?.capacity ?? null,
      homeCooperativeId: trip.van?.cooperativeId ?? null,
      driver: trip.driver,
      checkedInAt: trip.actualArrival ?? null,
      queuedAt: trip.queueEntry?.queuedAt ?? trip.actualArrival ?? null,
      trip: {
        id: trip.id,
        status: trip.status,
        direction: trip.direction,
        routeName: trip.route?.name ?? null,
        origin: trip.route?.origin ?? null,
        destination: trip.route?.destination ?? null,
        availableSeats: trip.availableSeats,
        totalSeats: trip.totalSeats,
      },
    });

    const queuedByLane = new Map();
    const unassigned = [];
    for (const trip of terminalTrips) {
      const cooperativeId = laneIdOf(trip);
      if (!cooperativeId) {
        unassigned.push(toEntry(trip));
        continue;
      }
      const lane = ensureLane(
        cooperativeId,
        trip.queueCooperative?.name ?? trip.van?.cooperative?.name ?? 'Cooperative',
      );
      const entry = toEntry(trip);
      if (trip.status === 'DEPARTING') lane.departing.push(entry);
      else if (trip.status === 'BOARDING') lane.boarding.push(entry);
      else if (trip.status === 'DELAYED') lane.delayed.push(entry);
      else if (trip.status === 'QUEUED') {
        if (!queuedByLane.has(cooperativeId)) queuedByLane.set(cooperativeId, []);
        queuedByLane.get(cooperativeId).push({ trip, entry });
      }
    }

    for (const [cooperativeId, items] of queuedByLane.entries()) {
      items.sort((a, b) => {
        const diff = new Date(queueEntryTime(a.trip)).getTime() - new Date(queueEntryTime(b.trip)).getTime();
        if (diff !== 0) return diff;
        const aNum = a.trip.queueEntry?.queueNumber == null ? 0n : BigInt(a.trip.queueEntry.queueNumber);
        const bNum = b.trip.queueEntry?.queueNumber == null ? 0n : BigInt(b.trip.queueEntry.queueNumber);
        return aNum < bNum ? -1 : aNum > bNum ? 1 : a.trip.id.localeCompare(b.trip.id);
      });
      const lane = laneMap.get(cooperativeId);
      items.forEach(({ entry }, index) => lane.queued.push({ ...entry, queuePosition: index + 1 }));
    }

    return res.status(200).json({
      lanes: Array.from(laneMap.values()).sort((a, b) => a.cooperativeName.localeCompare(b.cooperativeName)),
      // Kept as an empty array for older dispatcher clients. New check-ins are
      // automatically assigned and must never wait for a manual queue choice.
      pending: [],
      unassigned,
      cooperatives: cooperatives.map((item) => ({ id: item.id, name: item.name })),
    });
  } catch (error) {
    return handleError(res, error, 'getTerminalVans', 'Failed to load vans at the terminal.');
  }
};

// ─── Driver GPS ingestion ────────────────────────────────────────────────────
function validateFix(fix) {
  if (
    !fix || typeof fix.lat !== 'number' || typeof fix.lng !== 'number' ||
    !Number.isFinite(fix.lat) || !Number.isFinite(fix.lng)
  ) return 'lat and lng must be numbers.';
  if (fix.lat < -90 || fix.lat > 90 || fix.lng < -180 || fix.lng > 180) {
    return 'Coordinates out of range.';
  }
  return null;
}

export const updateDriverLocation = async (req, res) => {
  try {
    const { tripId, tripIds, lat, lng, speed, accuracy, heading, timestamp, fixes } = req.body ?? {};
    const userId = req.user?.id;
    if (!userId) return res.status(401).json({ error: 'Authentication required.' });

    const targetIds = Array.from(new Set([
      ...(Array.isArray(tripIds) ? tripIds : []),
      ...(tripId ? [tripId] : []),
    ].filter((id) => typeof id === 'string' && id.length > 0)));

    if (targetIds.length === 0) return res.status(400).json({ error: 'tripId is required.' });
    if (targetIds.length > MAX_TRIPS_PER_FIX) {
      return res.status(400).json({ error: `Too many trips in one update (max ${MAX_TRIPS_PER_FIX}).` });
    }

    const isBatch = Array.isArray(fixes) && fixes.length > 0;
    let fixList;
    if (isBatch) {
      const sliced = fixes.slice(-MAX_BATCH_FIXES);
      const now = Date.now();
      const candidates = sliced.map((fix, index) => ({
        lat: fix?.lat,
        lng: fix?.lng,
        speed: fix?.speed,
        accuracy: fix?.accuracy,
        heading: fix?.heading,
        timestamp: Number.isFinite(fix?.timestamp)
          ? fix.timestamp
          : now - (sliced.length - 1 - index) * 1000,
      }));
      const valid = candidates.filter((fix) => !validateFix(fix));
      if (valid.length === 0) {
        return res.status(400).json({ error: validateFix(candidates[0]) ?? 'No valid fixes supplied.' });
      }
      fixList = valid.sort((a, b) => a.timestamp - b.timestamp);
    } else {
      const single = { lat, lng, speed, accuracy, heading, timestamp };
      const error = validateFix(single);
      if (error) return res.status(400).json({ error });
      fixList = [single];
    }

    const trips = await prisma.trip.findMany({
      where: { id: { in: targetIds } },
      select: { id: true, driverId: true, status: true },
    });
    if (trips.length !== targetIds.length) return res.status(404).json({ error: 'Trip not found.' });
    if (trips.some((trip) => trip.driverId !== userId)) {
      return res.status(403).json({ error: 'You are not the driver of this trip.' });
    }

    const activeTrips = trips.filter((trip) => !['COMPLETED', 'CANCELLED'].includes(trip.status));
    if (activeTrips.length === 0) return res.status(400).json({ error: 'Trip is no longer active.' });

    const results = [];
    let firstEntry = null;
    for (const trip of activeTrips) {
      let acceptedEntry = null;
      let lastReason = null;
      let currentEntry = null;
      for (const fix of fixList) {
        const result = ingestLocation(trip.id, fix);
        currentEntry = result.entry ?? currentEntry;
        if (result.accepted) acceptedEntry = result.entry;
        else lastReason = result.reason;
      }
      if (acceptedEntry) {
        try {
          getIo()?.to('map').emit('van_moved', { tripId: trip.id, ...acceptedEntry });
        } catch (error) {
          console.error('[updateDriverLocation emit]', error);
        }
      }
      results.push({ tripId: trip.id, accepted: !!acceptedEntry, reason: acceptedEntry ? null : lastReason });
      if (!firstEntry) firstEntry = currentEntry;
    }

    return res.status(200).json({
      ok: true,
      entry: firstEntry,
      accepted: results.some((result) => result.accepted),
      results,
      serverTime: Date.now(),
    });
  } catch (error) {
    return handleError(res, error, 'updateDriverLocation', 'Failed to record location.');
  }
};

// ─── Persist seat counts ─────────────────────────────────────────────────────
export const updateTripSeats = async (req, res) => {
  try {
    const { id } = req.params;
    const { availableSeats, totalSeats } = req.body ?? {};
    const userId = req.user?.id;
    if (!userId) return res.status(401).json({ error: 'Authentication required.' });
    if (typeof availableSeats !== 'number' || typeof totalSeats !== 'number') {
      return res.status(400).json({ error: 'availableSeats and totalSeats must be numbers.' });
    }
    if (!Number.isInteger(availableSeats) || !Number.isInteger(totalSeats)) {
      return res.status(400).json({ error: 'Seat counts must be whole numbers.' });
    }
    if (totalSeats < 1 || totalSeats > 100) return res.status(400).json({ error: 'totalSeats must be between 1 and 100.' });
    if (availableSeats < 0 || availableSeats > totalSeats) {
      return res.status(400).json({ error: 'availableSeats must be between 0 and totalSeats.' });
    }

    const trip = await prisma.trip.findUnique({
      where: { id },
      select: { id: true, driverId: true, status: true },
    });
    if (!trip) return res.status(404).json({ error: 'Trip not found.' });
    if (trip.driverId !== userId) return res.status(403).json({ error: 'You are not the driver of this trip.' });
    if (['COMPLETED', 'CANCELLED'].includes(trip.status)) {
      return res.status(400).json({ error: 'Trip is no longer active.' });
    }

    await prisma.trip.update({ where: { id }, data: { availableSeats, totalSeats } });
    emitFleetEvent('seat_update_broadcast', { tripId: id, availableSeats, totalSeats });
    return res.status(200).json({ ok: true, availableSeats, totalSeats });
  } catch (error) {
    return handleError(res, error, 'updateTripSeats', 'Failed to save seat counts.');
  }
};

// ─── Driver status updates ───────────────────────────────────────────────────
export const updateTripStatus = async (req, res) => {
  try {
    const { id } = req.params;
    const { newStatus } = req.body ?? {};
    const userId = req.user?.id;
    if (!userId) throw new HttpError(401, 'Authentication required.');
    if (req.user?.role !== 'DRIVER') {
      throw new HttpError(403, 'Only the assigned driver may update trip status. Terminal departure is confirmed by QR scan.');
    }
    if (typeof newStatus !== 'string' || !Object.hasOwn(VALID_TRANSITIONS, newStatus)) {
      throw new HttpError(400, 'A valid newStatus is required.');
    }

    let promotedTrip = null;
    const updatedTrip = await prisma.$transaction(async (tx) => {
      const trip = await tx.trip.findUnique({
        where: { id },
        include: { van: { select: { cooperativeId: true } } },
      });
      if (!trip) throw new HttpError(404, 'Trip not found.');
      if (trip.driverId !== userId) throw new HttpError(403, 'You are not the driver of this trip.');
      await lockVan(tx, trip.vanId);

      if (newStatus === 'ARRIVING') {
        throw new HttpError(400, 'The arriving status is legacy only. The dispatcher checks vans in at the terminal.');
      }
      const allowed = VALID_TRANSITIONS[trip.status] ?? [];
      if (!allowed.includes(newStatus)) {
        throw new HttpError(400, `Invalid transition. Cannot move from ${trip.status} to ${newStatus}.`);
      }
      if (newStatus === 'COMPLETED' && trip.direction !== 'RETURN') {
        throw new HttpError(400, 'Your outbound trip must be checked in by the dispatcher at the terminal first.');
      }
      if (newStatus === 'COMPLETED' && trip.direction === 'RETURN' && !trip.actualDeparture) {
        throw new HttpError(400, 'The dispatcher must scan the van out of the terminal before the return trip can be completed.');
      }
      if (newStatus === 'DEPARTED' && trip.direction === 'RETURN') {
        throw new HttpError(400, 'Leaving the terminal must be confirmed by the dispatcher scanning your van QR code.');
      }

      const cooperativeId = trip.queueCooperativeId ?? trip.van?.cooperativeId ?? null;
      if (trip.direction === 'RETURN' && cooperativeId) await lockQueue(tx, cooperativeId);

      const data = { status: newStatus };
      if (newStatus === 'DEPARTED' && trip.direction === 'OUTBOUND' && !trip.actualDeparture) {
        data.actualDeparture = new Date();
      }
      const updated = await tx.trip.update({ where: { id }, data, include: TRIP_INCLUDE });
      await tx.tripStatusHistory.create({ data: { tripId: id, status: newStatus, recordedById: userId } });

      if (newStatus === 'CANCELLED') {
        await tx.queueEntry.updateMany({
          where: { tripId: id, cancelledAt: null, departedAt: null },
          data: { cancelledAt: new Date() },
        });
      }
      if (['COMPLETED', 'CANCELLED'].includes(newStatus)) {
        await releaseVanIfFree(tx, trip.vanId, id);
      }

      // A return van keeps the cooperative's one boarding slot while it is
      // BOARDING, DEPARTING or DELAYED. Only cancellation frees that slot from
      // this driver endpoint; successful departure frees it in the QR handler.
      if (
        trip.direction === 'RETURN' &&
        TERMINAL_SLOT_STATUSES.includes(trip.status) &&
        newStatus === 'CANCELLED' &&
        cooperativeId
      ) {
        promotedTrip = await promoteNextQueuedTrip(tx, cooperativeId, userId);
      }
      return updated;
    });

    emitFleetEvent('trip_status_changed', {
      tripId: updatedTrip.id,
      status: updatedTrip.status,
      trip: updatedTrip,
    });
    if (['COMPLETED', 'CANCELLED'].includes(updatedTrip.status)) {
      clearTripLocation(updatedTrip.id);
      broadcastStopTracking(updatedTrip.id, updatedTrip.driverId);
      emitFleetEvent('trip_removed', { tripId: updatedTrip.id });
    }
    if (promotedTrip) {
      emitFleetEvent('trip_status_changed', {
        tripId: promotedTrip.id,
        status: promotedTrip.status,
        trip: promotedTrip,
      });
    }
    return res.status(200).json({ message: 'Status updated', trip: withVanQrToken(updatedTrip) });
  } catch (error) {
    return handleError(res, error, 'updateTripStatus', 'Failed to update trip status.');
  }
};

// ─── Permanent van QR: check-in and exit ──────────────────────────────────────
const isExitScannable = (trip) => trip.direction === 'RETURN' && trip.status === 'DEPARTING';
const isCheckInScannable = (trip) => trip.direction === 'OUTBOUND' && CHECK_IN_STATUSES.includes(trip.status);

export const handleQrScan = async (req, res) => {
  try {
    assertDispatcher(req);
    const { qrToken } = req.body ?? {};
    const userId = req.user?.id;
    if (!userId) throw new HttpError(401, 'Authentication required.');
    if (typeof qrToken !== 'string' || !qrToken.trim()) {
      throw new HttpError(400, 'qrToken is required.');
    }

    // Only the signed van identifier is trusted from the sticker. A client
    // supplied tripId is intentionally ignored; the server resolves the one
    // currently valid checkpoint from the van's persisted trips.
    const vanId = verifyVanQrToken(qrToken);
    if (!vanId) throw new HttpError(400, 'Invalid or unrecognized van QR code.');

    const result = await prisma.$transaction(async (tx) => {
      await lockVan(tx, vanId);
      const van = await tx.van.findUnique({
        where: { id: vanId },
        include: { cooperative: true },
      });
      if (!van) throw new HttpError(404, 'This QR code refers to a van that no longer exists.');

      const activeTrips = await tx.trip.findMany({
        where: { vanId, status: { notIn: ['COMPLETED', 'CANCELLED'] } },
        orderBy: [{ scheduledTime: 'asc' }, { id: 'asc' }],
      });
      const candidates = activeTrips.filter((trip) => isExitScannable(trip) || isCheckInScannable(trip));

      if (candidates.length === 0) {
        const existingReturn = activeTrips.find((trip) => trip.direction === 'RETURN');
        if (existingReturn?.status === 'QUEUED') {
          throw new HttpError(409, `${van.plateNumber} is already checked in and waiting in its cooperative queue.`);
        }
        if (existingReturn && TERMINAL_SLOT_STATUSES.includes(existingReturn.status)) {
          throw new HttpError(409, `${van.plateNumber} is already in the terminal boarding process. Scan again only when the driver is ready to depart.`);
        }
        if (existingReturn?.status === 'DEPARTED') {
          throw new HttpError(409, `${van.plateNumber} has already been scanned out of the terminal.`);
        }
        if (activeTrips.length === 0) {
          throw new HttpError(400, `${van.plateNumber} has no active trip right now.`);
        }
        throw new HttpError(400, `${van.plateNumber} is not at a valid QR checkpoint yet. The outbound driver must mark the trip DEPARTED, or the return driver must mark Ready to Depart.`);
      }
      if (candidates.length > 1) {
        throw new HttpError(409, `More than one trip for ${van.plateNumber} is ready for a QR checkpoint. Resolve the active trip before scanning this permanent van QR.`);
      }

      const trip = candidates[0];

      // EXIT: do not promote the next van until this dispatcher scan records
      // the physical terminal departure.
      if (isExitScannable(trip)) {
        const cooperativeId = trip.queueCooperativeId ?? van.cooperativeId;
        if (!cooperativeId) throw new HttpError(409, `${van.plateNumber} has no approved cooperative queue.`);
        await lockQueue(tx, cooperativeId);
        const checkedOutAt = new Date();
        const departed = await tx.trip.update({
          where: { id: trip.id },
          data: { status: 'DEPARTED', actualDeparture: checkedOutAt },
          include: TRIP_INCLUDE,
        });
        await tx.tripStatusHistory.create({
          data: { tripId: trip.id, status: 'DEPARTED', recordedById: userId },
        });
        await tx.attendance.updateMany({
          where: { tripId: trip.id, checkOutAt: null },
          data: { checkOutAt: checkedOutAt },
        });
        await tx.queueEntry.updateMany({
          where: { tripId: trip.id, departedAt: null, cancelledAt: null },
          data: { departedAt: checkedOutAt },
        });
        await tx.qrScanLog.create({
          data: {
            tripId: trip.id,
            vanId,
            scannedById: userId,
            action: 'TERMINAL_EXIT_DEPARTED',
          },
        });
        const promoted = await promoteNextQueuedTrip(tx, cooperativeId, userId);
        return { kind: 'EXIT', trip: departed, promoted, queueCooperativeId: cooperativeId };
      }

      // CHECK-IN: approved cooperative comes only from the van record, never
      // from QR text or a dispatcher form. Existing queued vans are promoted
      // first if a slot was left free by legacy data/cancellation.
      if (!van.cooperativeId || !van.cooperative) {
        throw new HttpError(409, `${van.plateNumber} has no approved cooperative assigned. Ask an administrator to approve its cooperative before terminal check-in.`);
      }
      if (van.cooperative.isActive === false) {
        throw new HttpError(409, `The cooperative assigned to ${van.plateNumber} is inactive. Contact an administrator.`);
      }
      const cooperativeId = van.cooperativeId;
      await lockQueue(tx, cooperativeId);
      const promotedBeforeArrival = await promoteNextQueuedTrip(tx, cooperativeId, userId);
      const slotOccupied = await tx.trip.findFirst({
        where: {
          direction: 'RETURN',
          status: { in: TERMINAL_SLOT_STATUSES },
          OR: [
            { queueCooperativeId: cooperativeId },
            { queueCooperativeId: null, van: { is: { cooperativeId } } },
          ],
        },
        select: { id: true },
      });
      const nextStatus = slotOccupied ? 'QUEUED' : 'BOARDING';
      const checkedInAt = new Date();

      const priorAttendance = await tx.attendance.findUnique({ where: { tripId: trip.id } });
      if (priorAttendance) {
        throw new HttpError(409, `${van.plateNumber} already has an attendance record for this trip.`);
      }
      const priorQueueEntry = await tx.queueEntry.findUnique({ where: { tripId: trip.id } });
      if (priorQueueEntry) {
        throw new HttpError(409, `${van.plateNumber} already has a queue entry for this trip.`);
      }

      const checkedInTrip = await tx.trip.update({
        where: { id: trip.id },
        data: {
          status: nextStatus,
          direction: 'RETURN',
          queueCooperativeId: cooperativeId,
          actualArrival: trip.actualArrival ?? checkedInAt,
        },
        include: TRIP_INCLUDE,
      });
      await tx.queueEntry.create({
        data: { tripId: trip.id, cooperativeId, queuedAt: checkedInAt },
      });
      await tx.attendance.create({
        data: {
          tripId: trip.id,
          vanId,
          scannedById: userId,
          checkInAt: checkedInAt,
        },
      });
      await tx.tripStatusHistory.create({
        data: { tripId: trip.id, status: nextStatus, recordedById: userId },
      });
      await tx.qrScanLog.create({
        data: {
          tripId: trip.id,
          vanId,
          scannedById: userId,
          action: nextStatus === 'BOARDING' ? 'TERMINAL_CHECK_IN_BOARDING' : 'TERMINAL_CHECK_IN_QUEUED',
        },
      });

      let queuePosition = null;
      if (nextStatus === 'QUEUED') {
        const queuedAhead = await tx.trip.findMany({
          where: {
            direction: 'RETURN',
            status: 'QUEUED',
            id: { not: trip.id },
            OR: [
              { queueCooperativeId: cooperativeId },
              { queueCooperativeId: null, van: { is: { cooperativeId } } },
            ],
          },
          include: { queueEntry: true },
        });
        queuePosition = queuedAhead.filter((item) => {
          if (item.queueEntry) return !item.queueEntry.cancelledAt && !item.queueEntry.departedAt;
          return true; // legacy queued trip without QueueEntry; actualArrival is its FIFO timestamp
        }).length + 1;
      }

      return {
        kind: 'CHECK_IN',
        trip: checkedInTrip,
        queued: nextStatus === 'QUEUED',
        queuePosition,
        queueCooperativeId: cooperativeId,
        promoted: promotedBeforeArrival,
      };
    });

    emitFleetEvent('trip_status_changed', {
      tripId: result.trip.id,
      status: result.trip.status,
      trip: result.trip,
    });
    if (result.promoted) {
      emitFleetEvent('trip_status_changed', {
        tripId: result.promoted.id,
        status: result.promoted.status,
        trip: result.promoted,
      });
    }

    const plate = result.trip.van?.plateNumber ?? 'Van';
    const destination = result.trip.route?.origin ?? 'its municipality';
    const message = result.kind === 'EXIT'
      ? `${plate} cleared to leave — departed for ${destination}.`
      : result.queued
        ? `${plate} checked in automatically under ${result.trip.van?.cooperative?.name ?? 'its cooperative'}; queue position ${result.queuePosition}.`
        : `${plate} checked in automatically under ${result.trip.van?.cooperative?.name ?? 'its cooperative'} and may board now.`;

    return res.status(200).json({
      message,
      kind: result.kind,
      trip: result.trip,
      queued: result.queued ?? false,
      queuePosition: result.queuePosition ?? null,
      needsQueue: false,
      homeCooperativeId: result.trip.van?.cooperativeId ?? null,
      promotedTrip: result.promoted ?? null,
    });
  } catch (error) {
    return handleError(res, error, 'handleQrScan', 'Failed to process van QR scan.');
  }
};

// ─── Driver's active trips ───────────────────────────────────────────────────
export const getMyTrips = async (req, res) => {
  try {
    const trips = await prisma.trip.findMany({
      where: { driverId: req.user.id, status: { notIn: ['COMPLETED', 'CANCELLED'] } },
      include: TRIP_INCLUDE,
      orderBy: { scheduledTime: 'desc' },
    });
    return res.status(200).json(trips.map(withVanQrToken));
  } catch (error) {
    return handleError(res, error, 'getMyTrips', 'Failed to fetch assigned trips.');
  }
};

// ─── Driver self-starts outbound municipality trip ───────────────────────────
export const selfStartTrip = async (req, res) => {
  try {
    const { origin, destination, routeName } = req.body ?? {};
    if (![origin, destination, routeName].every((value) => typeof value === 'string' && value.trim())) {
      return res.status(400).json({ error: 'origin, destination, and routeName are all required.' });
    }
    const driverUserId = req.user?.id;
    const driverWithVan = await prisma.user.findUnique({
      where: { id: driverUserId },
      include: { assignedVan: true },
    });
    if (!driverWithVan?.assignedVan) {
      return res.status(400).json({ error: 'Your account is not assigned to a van. Contact the dispatcher.' });
    }
    if (!driverWithVan.isActive) return res.status(403).json({ error: 'Your driver account is inactive.' });

    const van = driverWithVan.assignedVan;
    if (van.status === 'MAINTENANCE') {
      return res.status(400).json({ error: `Van ${van.plateNumber} is under maintenance. Contact the dispatcher.` });
    }

    const newTrip = await prisma.$transaction(async (tx) => {
      await lockDriver(tx, driverUserId);
      await lockVan(tx, van.id);
      let route = await tx.route.findFirst({ where: { name: routeName.trim() } });
      if (!route) {
        try {
          route = await tx.route.create({
            data: { name: routeName.trim(), origin: origin.trim(), destination: destination.trim() },
          });
        } catch (error) {
          if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2002') {
            route = await tx.route.findFirst({ where: { name: routeName.trim() } });
          } else throw error;
        }
      }
      if (!route) throw new HttpError(500, 'Failed to resolve route for this trip.');
      await assertNoDuplicateActiveTrip(tx, driverUserId, route);

      const vanClaim = await tx.van.updateMany({
        where: { id: van.id, status: { in: ['IDLE', 'ON_TRIP'] } },
        data: { status: 'ON_TRIP' },
      });
      if (vanClaim.count === 0) {
        throw new HttpError(400, `Van ${van.plateNumber} is not available for a new trip.`);
      }
      return tx.trip.create({
        data: {
          routeId: route.id,
          vanId: van.id,
          driverId: driverUserId,
          status: 'BOARDING',
          direction: 'OUTBOUND',
          scheduledTime: new Date(),
          availableSeats: van.capacity,
          totalSeats: van.capacity,
        },
        include: TRIP_INCLUDE,
      });
    });

    emitFleetEvent('trip_dispatched', { trip: newTrip });
    emitFleetEvent('trip_status_changed', { tripId: newTrip.id, status: newTrip.status, trip: newTrip });
    broadcastStartTracking(newTrip);
    return res.status(201).json(withVanQrToken(newTrip));
  } catch (error) {
    return handleError(res, error, 'selfStartTrip', 'Failed to start your trip. Please try again.');
  }
};

// ─── Dispatcher resources ────────────────────────────────────────────────────
export const getDispatchResources = async (req, res) => {
  try {
    const [routes, vans, drivers] = await Promise.all([
      prisma.route.findMany({ orderBy: { name: 'asc' } }),
      prisma.van.findMany({
        where: { status: { in: ['IDLE', 'ON_TRIP'] } },
        include: { cooperative: true },
      }),
      prisma.user.findMany({ where: { role: 'DRIVER', isActive: true } }),
    ]);
    return res.status(200).json({ routes, vans, drivers });
  } catch (error) {
    return handleError(res, error, 'getDispatchResources', 'Failed to load dispatch resources.');
  }
};

// ─── Dispatcher creates an outbound trip ─────────────────────────────────────
export const createTrip = async (req, res) => {
  try {
    const { routeId, vanId, driverId } = req.body ?? {};
    if (!routeId || !vanId || !driverId) {
      return res.status(400).json({ error: 'routeId, vanId, and driverId are all required.' });
    }
    const trip = await prisma.$transaction(async (tx) => {
      await lockDriver(tx, driverId);
      await lockVan(tx, vanId);
      const route = await tx.route.findUnique({ where: { id: routeId } });
      if (!route) throw new HttpError(400, 'Dispatch failed: route not found.');
      const [van, driver] = await Promise.all([
        tx.van.findUnique({ where: { id: vanId } }),
        tx.user.findUnique({ where: { id: driverId }, select: { id: true, role: true, isActive: true } }),
      ]);
      if (!van) throw new HttpError(400, 'Dispatch failed: van not found.');
      if (van.status === 'MAINTENANCE') throw new HttpError(400, 'Dispatch failed: this van is under maintenance.');
      if (!driver || driver.role !== 'DRIVER' || !driver.isActive) {
        throw new HttpError(400, 'Dispatch failed: select an active approved driver.');
      }
      await assertNoDuplicateActiveTrip(tx, driverId, route);
      await tx.van.update({ where: { id: vanId }, data: { status: 'ON_TRIP' } });
      return tx.trip.create({
        data: {
          routeId,
          vanId,
          driverId,
          status: 'BOARDING',
          direction: 'OUTBOUND',
          scheduledTime: new Date(),
          availableSeats: van.capacity ?? 14,
          totalSeats: van.capacity ?? 14,
        },
        include: TRIP_INCLUDE,
      });
    });
    emitFleetEvent('trip_dispatched', { trip });
    emitFleetEvent('trip_status_changed', { tripId: trip.id, status: trip.status, trip });
    broadcastStartTracking(trip);
    return res.status(201).json({ message: 'Trip successfully dispatched!', trip });
  } catch (error) {
    return handleError(res, error, 'createTrip', 'Failed to dispatch trip.');
  }
};

// ─── Public live trips ───────────────────────────────────────────────────────
export const getLiveTrips = async (req, res) => {
  try {
    const activeTrips = await prisma.trip.findMany({
      where: { status: { notIn: ['COMPLETED', 'CANCELLED'] } },
      include: TRIP_INCLUDE,
      orderBy: { scheduledTime: 'desc' },
    });
    return res.status(200).json(activeTrips.map((trip) => ({
      ...trip,
      liveLocation: getLiveLocation(trip.id),
    })));
  } catch (error) {
    console.error('[getLiveTrips]', error);
    return res.status(500).json({ error: 'Failed to fetch live dispatch data.' });
  }
};
