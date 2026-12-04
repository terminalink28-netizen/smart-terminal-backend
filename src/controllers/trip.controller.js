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

// A permanent QR identifies a VAN, not a particular trip. Therefore one van
// (and its assigned driver) may have only one unfinished trip at a time.
const ACTIVE_STATUSES = [
  'SCHEDULED',
  'BOARDING',
  'DEPARTING',
  'DEPARTED',
  'ARRIVING',
  'QUEUED', // legacy records only
  'DELAYED',
];

// Drivers may adjust trip-level capacity while boarding or travelling.
// Van.capacity remains the permanent, administrator-managed fallback.
const SEAT_EDITABLE_STATUSES = [
  'BOARDING',
  'DEPARTING',
  'DEPARTED',
  'ARRIVING',
  'DELAYED',
];

const VALID_TRANSITIONS = {
  BOARDING: ['DEPARTING', 'DELAYED', 'CANCELLED'],
  DEPARTING: ['DEPARTED', 'DELAYED', 'CANCELLED'],
  DEPARTED: ['DELAYED', 'COMPLETED'],
  ARRIVING: ['DELAYED', 'COMPLETED'], // legacy records only
  QUEUED: [], // legacy records are converted by the dispatcher terminal view
  DELAYED: ['BOARDING', 'DEPARTING', 'DEPARTED', 'COMPLETED', 'CANCELLED'],
  SCHEDULED: ['BOARDING', 'CANCELLED'],
  COMPLETED: [],
  CANCELLED: [],
};

const CHECK_IN_STATUSES = ['DEPARTED', 'ARRIVING'];
const TERMINAL_LIST_STATUSES = [
  'BOARDING',
  'DEPARTING',
  'QUEUED',
  'DELAYED',
];

const TRIP_INCLUDE = {
  driver: {
    select: {
      id: true,
      name: true,
      contactNumber: true,
      contactNumbers: true,
    },
  },
  route: true,
  van: {
    include: {
      cooperative: true,
    },
  },
  queueCooperative: true,
};

const TERMINAL_TRIP_INCLUDE = {
  ...TRIP_INCLUDE,
  queueEntry: true,
};

const MAX_TRIPS_PER_FIX = 10;
const MAX_BATCH_FIXES = 50;
const HOME_TERMINAL_NAME =
  'Provincial Integrated Transport Terminal and Business Complex';

class HttpError extends Error {
  constructor(statusCode, message) {
    super(message);
    this.statusCode = statusCode;
  }
}

function roleOf(req) {
  return String(req.user?.role ?? '').toUpperCase();
}

function assertDriver(req) {
  if (roleOf(req) !== 'DRIVER') {
    throw new HttpError(403, 'Only the assigned driver may perform this action.');
  }
}

function assertDispatcher(req) {
  if (!['ADMIN', 'DISPATCHER'].includes(roleOf(req))) {
    throw new HttpError(403, 'Only a dispatcher or admin may perform this action.');
  }
}

function withVanQrToken(trip) {
  if (!trip?.van?.id) return trip;

  return {
    ...trip,
    van: {
      ...trip.van,
      qrToken: signVanQrToken(trip.van.id),
    },
  };
}

function emitFleetEvent(event, payload) {
  try {
    const io = getIo();
    if (io) io.emit(event, payload);
  } catch (error) {
    console.error(`[socket emit:${event}]`, error);
  }
}

function handleError(
  res,
  error,
  context,
  fallbackMessage = 'Internal server error.',
) {
  if (error instanceof HttpError) {
    return res.status(error.statusCode).json({ error: error.message });
  }

  console.error(`[${context}]`, error);
  return res.status(500).json({ error: fallbackMessage });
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

async function acquireAdvisoryLock(tx, key) {
  // pg_advisory_xact_lock returns PostgreSQL's `void` type. Keep the lock
  // call in a subquery and return only an integer for Prisma 7's pg adapter.
  await tx.$queryRaw`
    SELECT 1::int AS locked
    FROM (
      SELECT pg_advisory_xact_lock(hashtext(${String(key)}))
    ) AS advisory_lock
  `;
}

async function lockDriver(tx, driverId) {
  await acquireAdvisoryLock(tx, `driver:${driverId}`);
}

async function lockVan(tx, vanId) {
  await acquireAdvisoryLock(tx, `van:${vanId}`);
}

// Called only after both driver and van advisory locks are held.
async function assertNoActiveTripForDriverOrVan(
  tx,
  { driverId, vanId, excludeTripId = null },
) {
  const conflict = await tx.trip.findFirst({
    where: {
      status: { in: ACTIVE_STATUSES },
      ...(excludeTripId ? { id: { not: excludeTripId } } : {}),
      OR: [
        { driverId },
        { vanId },
      ],
    },
    include: {
      van: { select: { plateNumber: true } },
      route: { select: { origin: true, name: true } },
    },
  });

  if (!conflict) return;

  if (conflict.vanId === vanId) {
    throw new HttpError(
      409,
      `Van ${conflict.van?.plateNumber ?? vanId} already has an unfinished trip. Complete or cancel that trip before starting another one.`,
    );
  }

  throw new HttpError(
    409,
    'This driver already has an unfinished trip. Complete or cancel it before starting another one.',
  );
}

async function releaseVanIfFree(tx, vanId, finishedTripId) {
  const stillActive = await tx.trip.count({
    where: {
      vanId,
      id: { not: finishedTripId },
      status: { in: ACTIVE_STATUSES },
    },
  });

  if (stillActive === 0) {
    await tx.van.update({
      where: { id: vanId },
      data: { status: 'IDLE' },
    });
  }
}

const laneIdOf = (trip) =>
  trip.queueCooperativeId ?? trip.van?.cooperativeId ?? null;

function queueEntryTime(trip) {
  return (
    trip.queueEntry?.queuedAt ??
    trip.actualArrival ??
    trip.scheduledTime ??
    new Date(0)
  );
}

/*
 * One-time compatibility conversion for old FIFO records.
 * It is deliberately called only by the authenticated dispatcher terminal
 * endpoint, never by the public live-trips endpoint. Legacy QueueEntry rows
 * are retained as history; they do not control current boarding order.
 */
async function activateLegacyQueuedReturns(tx, recordedById) {
  const legacyTrips = await tx.trip.findMany({
    where: {
      direction: 'RETURN',
      status: 'QUEUED',
    },
    select: {
      id: true,
      queueCooperativeId: true,
      van: {
        select: {
          cooperativeId: true,
          capacity: true,
        },
      },
    },
  });

  const activated = [];

  for (const legacyTrip of legacyTrips) {
    const cooperativeId =
      legacyTrip.queueCooperativeId ??
      legacyTrip.van?.cooperativeId ??
      null;

    const capacity = Number(legacyTrip.van?.capacity);

    const updated = await tx.trip.updateMany({
      where: {
        id: legacyTrip.id,
        direction: 'RETURN',
        status: 'QUEUED',
      },
      data: {
        status: 'BOARDING',
        ...(cooperativeId ? { queueCooperativeId: cooperativeId } : {}),
        ...(Number.isInteger(capacity) && capacity > 0
          ? { availableSeats: capacity, totalSeats: capacity }
          : {}),
      },
    });

    if (updated.count === 0) continue;

    await tx.tripStatusHistory.create({
      data: {
        tripId: legacyTrip.id,
        status: 'BOARDING',
        recordedById,
      },
    });

    const fullTrip = await tx.trip.findUnique({
      where: { id: legacyTrip.id },
      include: TRIP_INCLUDE,
    });

    if (fullTrip) activated.push(fullTrip);
  }

  return activated;
}

function broadcastActivatedLegacyTrips(trips) {
  for (const trip of trips) {
    emitFleetEvent('trip_status_changed', {
      tripId: trip.id,
      status: trip.status,
      trip,
    });

    emitFleetEvent('seat_update_broadcast', {
      tripId: trip.id,
      availableSeats: trip.availableSeats,
      totalSeats: trip.totalSeats,
    });
  }
}

// ─── Dispatcher terminal view ────────────────────────────────────────────────
export const getTerminalVans = async (req, res) => {
  try {
    assertDispatcher(req);

    const result = await prisma.$transaction(async (tx) => {
      const activatedTrips = await activateLegacyQueuedReturns(
        tx,
        req.user.id,
      );

      const [terminalTrips, cooperatives] = await Promise.all([
        tx.trip.findMany({
          where: {
            direction: 'RETURN',
            status: { in: TERMINAL_LIST_STATUSES },
          },
          include: TERMINAL_TRIP_INCLUDE,
          orderBy: [
            { actualArrival: 'asc' },
            { scheduledTime: 'asc' },
          ],
        }),
        tx.cooperative.findMany({
          orderBy: { name: 'asc' },
        }),
      ]);

      return { terminalTrips, cooperatives, activatedTrips };
    });

    broadcastActivatedLegacyTrips(result.activatedTrips);

    const { terminalTrips, cooperatives } = result;
    const laneMap = new Map();

    const ensureLane = (id, name) => {
      const key = id ?? 'unassigned';

      if (!laneMap.has(key)) {
        laneMap.set(key, {
          cooperativeId: id ?? null,
          cooperativeName: name ?? 'Unassigned cooperative',
          departing: [],
          boarding: [],
          queued: [], // legacy only
          delayed: [],
        });
      }

      return laneMap.get(key);
    };

    for (const cooperative of cooperatives) {
      ensureLane(cooperative.id, cooperative.name);
    }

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
        van: trip.van,
        driver: trip.driver,
        queueCooperative: trip.queueCooperative,
      },
    });

    const unassigned = [];
    const queuedByLane = new Map();

    for (const trip of terminalTrips) {
      const cooperativeId = laneIdOf(trip);

      if (!cooperativeId) {
        unassigned.push(toEntry(trip));
        continue;
      }

      const lane = ensureLane(
        cooperativeId,
        trip.queueCooperative?.name ??
          trip.van?.cooperative?.name ??
          'Cooperative',
      );

      const entry = toEntry(trip);

      if (trip.status === 'DEPARTING') {
        lane.departing.push(entry);
      } else if (trip.status === 'BOARDING') {
        lane.boarding.push(entry);
      } else if (trip.status === 'DELAYED') {
        lane.delayed.push(entry);
      } else if (trip.status === 'QUEUED') {
        if (!queuedByLane.has(cooperativeId)) {
          queuedByLane.set(cooperativeId, []);
        }
        queuedByLane.get(cooperativeId).push({ trip, entry });
      }
    }

    // Any QUEUED rows remaining after conversion are legacy/concurrent rows.
    for (const [cooperativeId, items] of queuedByLane.entries()) {
      items.sort((a, b) => {
        const diff =
          new Date(queueEntryTime(a.trip)).getTime() -
          new Date(queueEntryTime(b.trip)).getTime();

        if (diff !== 0) return diff;

        const aNum = a.trip.queueEntry?.queueNumber == null
          ? 0n
          : BigInt(a.trip.queueEntry.queueNumber);

        const bNum = b.trip.queueEntry?.queueNumber == null
          ? 0n
          : BigInt(b.trip.queueEntry.queueNumber);

        return aNum < bNum ? -1 : aNum > bNum ? 1 : a.trip.id.localeCompare(b.trip.id);
      });

      const lane = laneMap.get(cooperativeId);
      if (lane) {
        items.forEach(({ entry }, index) => {
          lane.queued.push({ ...entry, queuePosition: index + 1 });
        });
      }
    }

    const sortedLanes = Array.from(laneMap.values()).sort((a, b) =>
      a.cooperativeName.localeCompare(b.cooperativeName),
    );

    return res.status(200).json({
      lanes: sortedLanes,
      unassigned,
      // Backward compatibility for the earlier dispatcher dashboard.
      pending: unassigned,
      cooperatives: cooperatives.map((item) => ({
        id: item.id,
        name: item.name,
      })),
    });
  } catch (error) {
    return handleError(
      res,
      error,
      'getTerminalVans',
      'Failed to load vans at the terminal.',
    );
  }
};

// ─── Driver GPS ingestion ────────────────────────────────────────────────────
function validateFix(fix) {
  if (
    !fix ||
    typeof fix.lat !== 'number' ||
    typeof fix.lng !== 'number' ||
    !Number.isFinite(fix.lat) ||
    !Number.isFinite(fix.lng)
  ) {
    return 'lat and lng must be finite numbers.';
  }

  if (
    fix.lat < -90 || fix.lat > 90 ||
    fix.lng < -180 || fix.lng > 180
  ) {
    return 'Coordinates out of range.';
  }

  return null;
}

export const updateDriverLocation = async (req, res) => {
  try {
    assertDriver(req);

    const {
      tripId,
      tripIds,
      lat,
      lng,
      speed,
      accuracy,
      heading,
      timestamp,
      fixes,
    } = req.body ?? {};

    const userId = req.user.id;

    const targetIds = Array.from(new Set([
      ...(Array.isArray(tripIds) ? tripIds : []),
      ...(tripId ? [tripId] : []),
    ].filter((id) => typeof id === 'string' && id.length > 0)));

    if (targetIds.length === 0) {
      return res.status(400).json({ error: 'tripId is required.' });
    }

    if (targetIds.length > MAX_TRIPS_PER_FIX) {
      return res.status(400).json({
        error: `Too many trips in one update (max ${MAX_TRIPS_PER_FIX}).`,
      });
    }

    let fixList;

    if (Array.isArray(fixes) && fixes.length > 0) {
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

      fixList = candidates
        .filter((fix) => !validateFix(fix))
        .sort((a, b) => a.timestamp - b.timestamp);

      if (fixList.length === 0) {
        return res.status(400).json({
          error: validateFix(candidates[0]) ?? 'No valid fixes supplied.',
        });
      }
    } else {
      const single = {
        lat,
        lng,
        speed,
        accuracy,
        heading,
        timestamp,
      };

      const validationError = validateFix(single);
      if (validationError) {
        return res.status(400).json({ error: validationError });
      }

      fixList = [single];
    }

    const trips = await prisma.trip.findMany({
      where: { id: { in: targetIds } },
      select: { id: true, driverId: true, status: true },
    });

    if (trips.length !== targetIds.length) {
      return res.status(404).json({ error: 'Trip not found.' });
    }

    if (trips.some((trip) => trip.driverId !== userId)) {
      return res.status(403).json({
        error: 'You are not the driver of every requested trip.',
      });
    }

    const activeTrips = trips.filter(
      (trip) => !['COMPLETED', 'CANCELLED'].includes(trip.status),
    );

    if (activeTrips.length === 0) {
      return res.status(400).json({ error: 'Trip is no longer active.' });
    }

    const results = [];
    let firstEntry = null;

    for (const trip of activeTrips) {
      let acceptedEntry = null;
      let lastReason = null;
      let currentEntry = null;

      for (const fix of fixList) {
        const result = ingestLocation(trip.id, fix);
        currentEntry = result.entry ?? currentEntry;

        if (result.accepted) {
          acceptedEntry = result.entry;
        } else {
          lastReason = result.reason;
        }
      }

      if (acceptedEntry) {
        try {
          getIo()?.to('map').emit('van_moved', {
            tripId: trip.id,
            ...acceptedEntry,
          });
        } catch (error) {
          console.error('[updateDriverLocation emit]', error);
        }
      }

      results.push({
        tripId: trip.id,
        accepted: Boolean(acceptedEntry),
        reason: acceptedEntry ? null : lastReason,
      });

      if (!firstEntry) firstEntry = currentEntry;
    }

    return res.status(200).json({
      ok: true,
      entry: firstEntry,
      accepted: results.some((item) => item.accepted),
      results,
      serverTime: Date.now(),
    });
  } catch (error) {
    return handleError(
      res,
      error,
      'updateDriverLocation',
      'Failed to record location.',
    );
  }
};

// ─── Persist temporary trip seat availability and capacity ───────────────────
// Trip.totalSeats is the temporary capacity for this active trip. The permanent
// Van.capacity is never changed and is restored to the trip when the trip ends.
export const updateTripSeats = async (req, res) => {
  try {
    assertDriver(req);

    const { id } = req.params;
    const { availableSeats, totalSeats, direction } = req.body ?? {};
    const userId = req.user.id;

    if (typeof availableSeats !== 'number' || !Number.isInteger(availableSeats)) {
      throw new HttpError(400, 'availableSeats must be a whole number.');
    }

    if (typeof totalSeats !== 'number' || !Number.isInteger(totalSeats)) {
      throw new HttpError(400, 'totalSeats must be a whole number.');
    }

    if (!['OUTBOUND', 'RETURN'].includes(direction)) {
      throw new HttpError(400, 'The current trip direction is required when saving seats.');
    }

    const preflight = await prisma.trip.findUnique({
      where: { id },
      select: { id: true, vanId: true },
    });

    if (!preflight) {
      throw new HttpError(404, 'Trip not found.');
    }

    const result = await prisma.$transaction(async (tx) => {
      // The same lock serializes seat changes, QR check-in and trip completion.
      await lockVan(tx, preflight.vanId);

      const trip = await tx.trip.findUnique({
        where: { id },
        include: {
          van: {
            select: { id: true, capacity: true },
          },
        },
      });

      if (!trip) {
        throw new HttpError(404, 'Trip not found.');
      }

      if (trip.driverId !== userId) {
        throw new HttpError(403, 'You are not the driver of this trip.');
      }

      if (trip.direction !== direction) {
        throw new HttpError(
          409,
          'This seat update belongs to the previous trip leg. Refresh the trip before changing seats.',
        );
      }

      if (!SEAT_EDITABLE_STATUSES.includes(trip.status)) {
        throw new HttpError(
          409,
          'Trip capacity and available seats can only be changed while boarding or travelling.',
        );
      }

      const registeredCapacity = Number(trip.van?.capacity);
      if (
        !Number.isInteger(registeredCapacity) ||
        registeredCapacity < 1 ||
        registeredCapacity > 100
      ) {
        throw new HttpError(
          409,
          'The registered van capacity is invalid. Ask an administrator to correct it.',
        );
      }

      if (totalSeats < 1 || totalSeats > registeredCapacity) {
        throw new HttpError(
          400,
          `Temporary capacity must be between 1 and the van's registered capacity (${registeredCapacity}).`,
        );
      }

      if (availableSeats < 0 || availableSeats > totalSeats) {
        throw new HttpError(
          400,
          `Available seats must be between 0 and the temporary capacity (${totalSeats}).`,
        );
      }

      // Preserve the number of passengers already counted as aboard. A driver
      // may lower the temporary capacity only when the new value still covers
      // those occupied seats. The permanent Van.capacity remains unchanged.
      const oldTotal = Number.isInteger(trip.totalSeats) && trip.totalSeats > 0
        ? trip.totalSeats
        : registeredCapacity;
      const oldAvailable = Number.isInteger(trip.availableSeats)
        ? Math.min(oldTotal, Math.max(0, trip.availableSeats))
        : oldTotal;
      const occupiedSeats = oldTotal - oldAvailable;

      if (totalSeats < occupiedSeats) {
        throw new HttpError(
          409,
          `Capacity cannot be reduced below ${occupiedSeats} occupied seat${occupiedSeats === 1 ? '' : 's'}.`,
        );
      }

      const updated = await tx.trip.update({
        where: { id },
        data: {
          availableSeats,
          totalSeats,
        },
        select: {
          id: true,
          direction: true,
          status: true,
          availableSeats: true,
          totalSeats: true,
        },
      });

      return updated;
    });

    emitFleetEvent('seat_update_broadcast', {
      tripId: result.id,
      direction: result.direction,
      availableSeats: result.availableSeats,
      totalSeats: result.totalSeats,
    });

    return res.status(200).json({
      ok: true,
      ...result,
    });
  } catch (error) {
    return handleError(
      res,
      error,
      'updateTripSeats',
      'Failed to save seat counts.',
    );
  }
};

// ─── Driver status updates ───────────────────────────────────────────────────
export const updateTripStatus = async (req, res) => {
  try {
    assertDriver(req);

    const { id } = req.params;
    const { newStatus } = req.body ?? {};
    const userId = req.user.id;

    if (
      typeof newStatus !== 'string' ||
      !Object.hasOwn(VALID_TRANSITIONS, newStatus)
    ) {
      throw new HttpError(400, 'A valid newStatus is required.');
    }

    const preflight = await prisma.trip.findUnique({
      where: { id },
      select: { id: true, vanId: true },
    });

    if (!preflight) {
      throw new HttpError(404, 'Trip not found.');
    }

    const updatedTrip = await prisma.$transaction(async (tx) => {
      await lockVan(tx, preflight.vanId);

      const trip = await tx.trip.findUnique({
        where: { id },
        include: {
          van: {
            select: {
              id: true,
              capacity: true,
              cooperativeId: true,
            },
          },
        },
      });

      if (!trip) {
        throw new HttpError(404, 'Trip not found.');
      }

      if (trip.driverId !== userId) {
        throw new HttpError(403, 'You are not the driver of this trip.');
      }

      if (newStatus === 'ARRIVING') {
        throw new HttpError(
          400,
          'The arriving status is legacy only. The dispatcher checks vans in at the terminal.',
        );
      }

      const allowed = VALID_TRANSITIONS[trip.status] ?? [];
      if (!allowed.includes(newStatus)) {
        throw new HttpError(
          400,
          `Invalid transition. Cannot move from ${trip.status} to ${newStatus}.`,
        );
      }

      if (newStatus === 'DEPARTED' && trip.direction === 'RETURN') {
        throw new HttpError(
          400,
          'Leaving the terminal must be confirmed by the dispatcher scanning your van QR code.',
        );
      }

      if (newStatus === 'COMPLETED') {
        if (trip.direction !== 'RETURN') {
          throw new HttpError(
            400,
            'Your outbound trip must be checked in by the dispatcher at the terminal first.',
          );
        }

        if (!trip.actualDeparture) {
          throw new HttpError(
            400,
            'The dispatcher must scan the van out of the terminal before the return trip can be completed.',
          );
        }
      }

      const now = new Date();
      const data = { status: newStatus };

      if (
        newStatus === 'DEPARTED' &&
        trip.direction === 'OUTBOUND' &&
        !trip.actualDeparture
      ) {
        data.actualDeparture = now;
      }

      // Completion marks the driver's arrival back at the municipality.
      // Restore the trip's temporary values to the registered Van.capacity.
      // Van.capacity itself is never edited by the driver.
      if (newStatus === 'COMPLETED') {
        data.actualArrival = now;
      }

      if (['COMPLETED', 'CANCELLED'].includes(newStatus)) {
        const registeredCapacity = Number(trip.van?.capacity);
        if (
          Number.isInteger(registeredCapacity) &&
          registeredCapacity >= 1 &&
          registeredCapacity <= 100
        ) {
          data.totalSeats = registeredCapacity;
          data.availableSeats = registeredCapacity;
        }
      }

      const updated = await tx.trip.update({
        where: { id },
        data,
        include: TRIP_INCLUDE,
      });

      await tx.tripStatusHistory.create({
        data: {
          tripId: id,
          status: newStatus,
          recordedById: userId,
        },
      });

      if (newStatus === 'CANCELLED') {
        await tx.queueEntry.updateMany({
          where: {
            tripId: id,
            cancelledAt: null,
            departedAt: null,
          },
          data: { cancelledAt: now },
        });
      }

      if (['COMPLETED', 'CANCELLED'].includes(newStatus)) {
        await releaseVanIfFree(tx, trip.vanId, id);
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

    return res.status(200).json({
      message: 'Status updated',
      trip: withVanQrToken(updatedTrip),
    });
  } catch (error) {
    return handleError(
      res,
      error,
      'updateTripStatus',
      'Failed to update trip status.',
    );
  }
};

// ─── Permanent van QR: check-in and exit ──────────────────────────────────────
const isExitScannable = (trip) =>
  trip.direction === 'RETURN' && trip.status === 'DEPARTING';

const isCheckInScannable = (trip) =>
  trip.direction === 'OUTBOUND' && CHECK_IN_STATUSES.includes(trip.status);

export const handleQrScan = async (req, res) => {
  try {
    assertDispatcher(req);

    const { qrToken } = req.body ?? {};
    const userId = req.user?.id;

    if (!userId) {
      throw new HttpError(401, 'Authentication required.');
    }

    if (typeof qrToken !== 'string' || !qrToken.trim()) {
      throw new HttpError(400, 'qrToken is required.');
    }

    let vanId;
    try {
      vanId = verifyVanQrToken(qrToken);
    } catch {
      vanId = null;
    }

    if (!vanId || typeof vanId !== 'string') {
      throw new HttpError(400, 'Invalid or unrecognized van QR code.');
    }

    const result = await prisma.$transaction(async (tx) => {
      await lockVan(tx, vanId);

      const van = await tx.van.findUnique({
        where: { id: vanId },
        include: { cooperative: true },
      });

      if (!van) {
        throw new HttpError(
          404,
          'This QR code refers to a van that no longer exists.',
        );
      }

      if (van.status === 'MAINTENANCE') {
        throw new HttpError(
          409,
          `${van.plateNumber} is under maintenance and cannot be checked in or released.`,
        );
      }

      const activeTrips = await tx.trip.findMany({
        where: {
          vanId,
          status: { in: ACTIVE_STATUSES },
        },
        orderBy: [
          { scheduledTime: 'asc' },
          { id: 'asc' },
        ],
      });

      // This is a hard invariant for a permanent van-only QR.
      if (activeTrips.length > 1) {
        throw new HttpError(
          409,
          `${van.plateNumber} has more than one unfinished trip. An administrator must resolve the duplicate trips before this van can be scanned.`,
        );
      }

      if (activeTrips.length === 0) {
        throw new HttpError(
          400,
          `${van.plateNumber} has no unfinished trip. The driver must start a trip first.`,
        );
      }

      const trip = activeTrips[0];

      // ─── EXIT: dispatcher confirms return departure ────────────────────
      if (isExitScannable(trip)) {
        const checkedOutAt = new Date();

        const departed = await tx.trip.update({
          where: { id: trip.id },
          data: {
            status: 'DEPARTED',
            actualDeparture: checkedOutAt,
          },
          include: TRIP_INCLUDE,
        });

        await tx.tripStatusHistory.create({
          data: {
            tripId: trip.id,
            status: 'DEPARTED',
            recordedById: userId,
          },
        });

        const attendance = await tx.attendance.updateMany({
          where: {
            tripId: trip.id,
            checkOutAt: null,
          },
          data: { checkOutAt: checkedOutAt },
        });

        if (attendance.count === 0) {
          throw new HttpError(
            409,
            `${van.plateNumber} has no open check-in attendance record. Ask an administrator to review the trip before releasing it.`,
          );
        }

        // Close any legacy FIFO row. New check-ins never create one.
        await tx.queueEntry.updateMany({
          where: {
            tripId: trip.id,
            departedAt: null,
            cancelledAt: null,
          },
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

        return {
          kind: 'EXIT',
          trip: departed,
        };
      }

      // ─── CHECK-IN: every valid outbound arrival boards immediately ─────
      if (isCheckInScannable(trip)) {
        if (!van.cooperativeId || !van.cooperative) {
          throw new HttpError(
            409,
            `${van.plateNumber} has no approved cooperative assigned. Ask an administrator to approve its cooperative before terminal check-in.`,
          );
        }

        if (van.cooperative.isActive === false) {
          throw new HttpError(
            409,
            `The cooperative assigned to ${van.plateNumber} is inactive. Contact an administrator.`,
          );
        }

        const registeredCapacity = Number(van.capacity);
        if (
          !Number.isInteger(registeredCapacity) ||
          registeredCapacity < 1 ||
          registeredCapacity > 100
        ) {
          throw new HttpError(
            409,
            `${van.plateNumber} has an invalid registered capacity. Ask an administrator to correct it.`,
          );
        }

        // Keep any driver-selected temporary capacity for the return leg.
        // Everyone from the outbound leg has alighted, so all seats become free.
        const currentTripCapacity = Number(trip.totalSeats);
        const temporaryCapacity =
          Number.isInteger(currentTripCapacity) &&
          currentTripCapacity >= 1 &&
          currentTripCapacity <= registeredCapacity
            ? currentTripCapacity
            : registeredCapacity;

        const existingAttendance = await tx.attendance.findUnique({
          where: { tripId: trip.id },
        });

        if (existingAttendance) {
          throw new HttpError(
            409,
            `${van.plateNumber} has already been checked in for this trip.`,
          );
        }

        const checkedInAt = new Date();

        // No cooperative slot, no FIFO position, and no new QueueEntry.
        // Every eligible scanned van becomes BOARDING immediately.
        const checkedInTrip = await tx.trip.update({
          where: { id: trip.id },
          data: {
            status: 'BOARDING',
            direction: 'RETURN',
            queueCooperativeId: van.cooperativeId,
            actualArrival: checkedInAt,
            availableSeats: temporaryCapacity,
            totalSeats: temporaryCapacity,
          },
          include: TRIP_INCLUDE,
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
          data: {
            tripId: trip.id,
            status: 'BOARDING',
            recordedById: userId,
          },
        });

        await tx.qrScanLog.create({
          data: {
            tripId: trip.id,
            vanId,
            scannedById: userId,
            action: 'TERMINAL_CHECK_IN_BOARDING',
          },
        });

        return {
          kind: 'CHECK_IN',
          trip: checkedInTrip,
        };
      }

      if (trip.direction === 'RETURN' && trip.status === 'BOARDING') {
        throw new HttpError(
          409,
          `${van.plateNumber} is already checked in and may board passengers. Scan again only after the driver marks it ready to depart.`,
        );
      }

      if (trip.direction === 'RETURN' && trip.status === 'DEPARTED') {
        throw new HttpError(
          409,
          `${van.plateNumber} has already been scanned out of the terminal.`,
        );
      }

      if (trip.status === 'QUEUED') {
        throw new HttpError(
          409,
          `${van.plateNumber} has a legacy queued trip. Refresh the dispatcher terminal view to convert it to BOARDING.`,
        );
      }

      throw new HttpError(
        400,
        `${van.plateNumber} is not at a valid QR checkpoint. The outbound driver must mark the trip DEPARTED, or the return driver must mark it Ready to Depart.`,
      );
    });

    emitFleetEvent('trip_status_changed', {
      tripId: result.trip.id,
      status: result.trip.status,
      trip: result.trip,
    });

    if (result.kind === 'CHECK_IN') {
      emitFleetEvent('seat_update_broadcast', {
        tripId: result.trip.id,
        direction: result.trip.direction,
        availableSeats: result.trip.availableSeats,
        totalSeats: result.trip.totalSeats,
      });
    }

    const plate = result.trip.van?.plateNumber ?? 'Van';
    const destination = result.trip.route?.origin ?? 'its municipality';

    const message = result.kind === 'EXIT'
      ? `${plate} cleared to leave — departed for ${destination}.`
      : `${plate} checked in under ${result.trip.van?.cooperative?.name ?? 'its cooperative'}. It may board passengers now. Seats reset to ${result.trip.availableSeats}. Temporary capacity: ${result.trip.totalSeats}.`;

    return res.status(200).json({
      message,
      kind: result.kind,
      trip: result.trip,
      queued: false,
      queuePosition: null,
      needsQueue: false,
      homeCooperativeId: result.trip.van?.cooperativeId ?? null,
    });
  } catch (error) {
    return handleError(
      res,
      error,
      'handleQrScan',
      'Failed to process van QR scan.',
    );
  }
};

// ─── Driver's unfinished trip ────────────────────────────────────────────────
export const getMyTrips = async (req, res) => {
  try {
    assertDriver(req);

    const trips = await prisma.trip.findMany({
      where: {
        driverId: req.user.id,
        status: { in: ACTIVE_STATUSES },
      },
      include: TRIP_INCLUDE,
      orderBy: { scheduledTime: 'desc' },
    });

    return res.status(200).json(trips.map(withVanQrToken));
  } catch (error) {
    return handleError(
      res,
      error,
      'getMyTrips',
      'Failed to fetch assigned trips.',
    );
  }
};

// ─── Driver self-starts outbound trip ────────────────────────────────────────
export const selfStartTrip = async (req, res) => {
  try {
    assertDriver(req);

    const { origin: requestedOrigin, destination } = req.body ?? {};

    if (
      destination != null &&
      (typeof destination !== 'string' ||
        destination.trim().toLowerCase() !== HOME_TERMINAL_NAME.toLowerCase())
    ) {
      return res.status(400).json({
        error: `Outbound trips must have ${HOME_TERMINAL_NAME} as their destination.`,
      });
    }

    const driverUserId = req.user.id;

    const driverWithVan = await prisma.user.findUnique({
      where: { id: driverUserId },
      include: {
        assignedVan: {
          include: { cooperative: true },
        },
      },
    });

    if (!driverWithVan?.assignedVan) {
      return res.status(400).json({
        error: 'Your account is not assigned to a van. Contact the dispatcher.',
      });
    }

    if (!driverWithVan.isActive) {
      return res.status(403).json({ error: 'Your driver account is inactive.' });
    }

    const van = driverWithVan.assignedVan;
    if (van.status === 'MAINTENANCE') {
      return res.status(400).json({
        error: `Van ${van.plateNumber} is under maintenance. Contact the dispatcher.`,
      });
    }

    // Use the cooperative's registered base as the outbound origin. The
    // dashboard no longer asks the driver to select a municipality per trip.
    const cooperativeBase = van.cooperative?.registeredBase;
    const normalizedOrigin =
      typeof requestedOrigin === 'string' && requestedOrigin.trim()
        ? requestedOrigin.trim()
        : typeof cooperativeBase === 'string'
          ? cooperativeBase.trim()
          : '';

    if (!normalizedOrigin) {
      return res.status(400).json({
        error: 'Your cooperative registered base is not configured. Ask the administrator to update it before starting a trip.',
      });
    }

    const normalizedRouteName = `${normalizedOrigin} → ${HOME_TERMINAL_NAME}`;

    const newTrip = await prisma.$transaction(async (tx) => {
      await lockDriver(tx, driverUserId);
      await lockVan(tx, van.id);

      const currentDriver = await tx.user.findUnique({
        where: { id: driverUserId },
        include: { assignedVan: true },
      });

      if (!currentDriver?.isActive || currentDriver.assignedVan?.id !== van.id) {
        throw new HttpError(
          409,
          'Your driver or van assignment changed. Refresh your account and try again.',
        );
      }

      if (currentDriver.assignedVan.status === 'MAINTENANCE') {
        throw new HttpError(409, 'Your assigned van is under maintenance.');
      }

      await assertNoActiveTripForDriverOrVan(tx, {
        driverId: driverUserId,
        vanId: van.id,
      });

      let route = await tx.route.findFirst({
        where: { name: normalizedRouteName },
      });

      if (!route) {
        try {
          route = await tx.route.create({
            data: {
              name: normalizedRouteName,
              origin: normalizedOrigin,
              destination: HOME_TERMINAL_NAME,
            },
          });
        } catch (error) {
          if (
            error instanceof Prisma.PrismaClientKnownRequestError &&
            error.code === 'P2002'
          ) {
            route = await tx.route.findFirst({
              where: { name: normalizedRouteName },
            });
          } else {
            throw error;
          }
        }
      }

      if (!route) {
        throw new HttpError(500, 'Failed to resolve route for this trip.');
      }

      const capacity = Number(currentDriver.assignedVan.capacity);
      if (!Number.isInteger(capacity) || capacity < 1 || capacity > 100) {
        throw new HttpError(409, 'Your van has an invalid registered seat capacity.');
      }

      const claimed = await tx.van.updateMany({
        where: {
          id: van.id,
          status: { in: ['IDLE', 'ON_TRIP'] },
        },
        data: { status: 'ON_TRIP' },
      });

      if (claimed.count !== 1) {
        throw new HttpError(409, `Van ${van.plateNumber} is not available for a new trip.`);
      }

      return tx.trip.create({
        data: {
          routeId: route.id,
          vanId: van.id,
          driverId: driverUserId,
          status: 'BOARDING',
          direction: 'OUTBOUND',
          scheduledTime: new Date(),
          availableSeats: capacity,
          totalSeats: capacity,
        },
        include: TRIP_INCLUDE,
      });
    });

    emitFleetEvent('trip_dispatched', { trip: newTrip });
    emitFleetEvent('trip_status_changed', {
      tripId: newTrip.id,
      status: newTrip.status,
      trip: newTrip,
    });

    broadcastStartTracking(newTrip);

    return res.status(201).json({
      trip: withVanQrToken(newTrip),
    });
  } catch (error) {
    return handleError(
      res,
      error,
      'selfStartTrip',
      'Failed to start your trip. Please try again.',
    );
  }
};

// ─── Dispatcher resources ────────────────────────────────────────────────────
export const getDispatchResources = async (req, res) => {
  try {
    assertDispatcher(req);

    const [routes, vans, drivers] = await Promise.all([
      prisma.route.findMany({ orderBy: { name: 'asc' } }),
      prisma.van.findMany({
        where: {
          status: { in: ['IDLE', 'ON_TRIP'] },
          trips: {
            none: {
              status: { in: ACTIVE_STATUSES },
            },
          },
        },
        include: { cooperative: true },
      }),
      prisma.user.findMany({
        where: {
          role: 'DRIVER',
          isActive: true,
          assignedVanId: { not: null },
        },
      }),
    ]);

    return res.status(200).json({ routes, vans, drivers });
  } catch (error) {
    return handleError(
      res,
      error,
      'getDispatchResources',
      'Failed to load dispatch resources.',
    );
  }
};

// ─── Dispatcher creates an outbound trip ─────────────────────────────────────
export const createTrip = async (req, res) => {
  try {
    assertDispatcher(req);

    const { routeId, vanId, driverId } = req.body ?? {};

    if (!routeId || !vanId || !driverId) {
      return res.status(400).json({
        error: 'routeId, vanId, and driverId are all required.',
      });
    }

    const trip = await prisma.$transaction(async (tx) => {
      await lockDriver(tx, driverId);
      await lockVan(tx, vanId);

      const [route, van, driver] = await Promise.all([
        tx.route.findUnique({ where: { id: routeId } }),
        tx.van.findUnique({ where: { id: vanId } }),
        tx.user.findUnique({
          where: { id: driverId },
          select: {
            id: true,
            role: true,
            isActive: true,
            assignedVanId: true,
          },
        }),
      ]);

      if (!route) {
        throw new HttpError(400, 'Dispatch failed: route not found.');
      }

      if (!van) {
        throw new HttpError(400, 'Dispatch failed: van not found.');
      }

      if (van.status === 'MAINTENANCE') {
        throw new HttpError(400, 'Dispatch failed: this van is under maintenance.');
      }

      if (!driver || driver.role !== 'DRIVER' || !driver.isActive) {
        throw new HttpError(400, 'Dispatch failed: select an active approved driver.');
      }

      // A driver is permanently assigned to one van in this system.
      if (driver.assignedVanId !== vanId) {
        throw new HttpError(
          409,
          'The selected driver is not assigned to this van. Correct the driver/van assignment first.',
        );
      }

      await assertNoActiveTripForDriverOrVan(tx, {
        driverId,
        vanId,
      });

      const capacity = Number(van.capacity);
      if (!Number.isInteger(capacity) || capacity < 1 || capacity > 100) {
        throw new HttpError(409, 'The selected van has an invalid registered capacity.');
      }

      const claimed = await tx.van.updateMany({
        where: {
          id: vanId,
          status: { in: ['IDLE', 'ON_TRIP'] },
        },
        data: { status: 'ON_TRIP' },
      });

      if (claimed.count !== 1) {
        throw new HttpError(409, 'The selected van is no longer available. Refresh dispatch resources.');
      }

      return tx.trip.create({
        data: {
          routeId,
          vanId,
          driverId,
          status: 'BOARDING',
          direction: 'OUTBOUND',
          scheduledTime: new Date(),
          availableSeats: capacity,
          totalSeats: capacity,
        },
        include: TRIP_INCLUDE,
      });
    });

    emitFleetEvent('trip_dispatched', { trip });
    emitFleetEvent('trip_status_changed', {
      tripId: trip.id,
      status: trip.status,
      trip,
    });

    broadcastStartTracking(trip);

    return res.status(201).json({
      message: 'Trip successfully dispatched!',
      trip: withVanQrToken(trip),
    });
  } catch (error) {
    return handleError(
      res,
      error,
      'createTrip',
      'Failed to dispatch trip.',
    );
  }
};

// ─── Public live trips ───────────────────────────────────────────────────────
function getManilaDayRange(referenceDate = new Date()) {
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'Asia/Manila',
    year: 'numeric',
    month: 'numeric',
    day: 'numeric',
  }).formatToParts(referenceDate);

  const values = {};
  for (const part of parts) {
    if (part.type !== 'literal') values[part.type] = Number(part.value);
  }

  const manilaMidnightAsUtc = Date.UTC(
    values.year,
    values.month - 1,
    values.day,
  );

  const start = new Date(manilaMidnightAsUtc - 8 * 60 * 60 * 1000);
  const end = new Date(start.getTime() + 24 * 60 * 60 * 1000);

  return { start, end };
}

export const getLiveTrips = async (req, res) => {
  try {
    const { start, end } = getManilaDayRange();

    // Read-only endpoint: no legacy migration or other database writes here.
    const trips = await prisma.trip.findMany({
      where: {
        OR: [
          {
            status: {
              notIn: ['COMPLETED', 'CANCELLED'],
            },
          },
          {
            status: 'COMPLETED',
            OR: [
              { scheduledTime: { gte: start, lt: end } },
              { actualDeparture: { gte: start, lt: end } },
              { actualArrival: { gte: start, lt: end } },
            ],
          },
        ],
      },
      include: TRIP_INCLUDE,
      orderBy: { scheduledTime: 'desc' },
    });

    return res.status(200).json(
      trips.map((trip) => ({
        ...trip,
        liveLocation: getLiveLocation(trip.id),
      })),
    );
  } catch (error) {
    console.error('[getLiveTrips]', error);
    return res.status(500).json({
      error: 'Failed to fetch live dispatch data.',
    });
  }
};
