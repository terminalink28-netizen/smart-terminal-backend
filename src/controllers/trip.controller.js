// src/controllers/trip.controller.js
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

const pool    = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const adapter = new PrismaPg(pool);
const prisma  = new PrismaClient({ adapter });

// ─── State machine ────────────────────────────────────────────────────────────
//
// A trip is a full round trip, made of two legs tracked by `direction`:
//   OUTBOUND — municipality → terminal (driver self-starts here)
//   RETURN   — terminal → municipality (entered only via the dispatcher's
//              QR check-in at the terminal)
//
// Both legs share the same BOARDING → DEPARTING → DEPARTED shape. There is
// NO driver-side "approaching" step: once a van is DEPARTED on its OUTBOUND
// leg it is simply "on the way", and the dispatcher guards the terminal:
//
//   1. CHECK-IN  — scan an OUTBOUND + DEPARTED (or legacy ARRIVING) van.
//                  The van is now at the terminal and WAITING (status QUEUED,
//                  queueCooperativeId = null). It does not join any queue yet.
//   2. ASSIGN    — the dispatcher chooses which cooperative's queue the van
//                  joins (assignTripToQueue). Straight to BOARDING if that
//                  queue's boarding slot is free, otherwise QUEUED behind the
//                  vans already in it. There can be many queues, one per
//                  cooperative, and they never block each other.
//   3. EXIT      — scan a RETURN + DEPARTING van → DEPARTED (van leaves).
//
// Everything else is driven by the driver's own buttons. The driver can NOT
// move a RETURN trip to DEPARTED themselves (that is the exit scan), and
// cannot COMPLETE an OUTBOUND trip (that is the check-in scan).
//
// A driver may run several trips at the same time, as long as they start from
// different municipalities (see assertNoDuplicateActiveTrip).

const VALID_TRANSITIONS = {
  BOARDING:   ['DEPARTING', 'DELAYED', 'CANCELLED'],
  DEPARTING:  ['DEPARTED', 'DELAYED'], // DEPARTED on RETURN leg is gated, see below
  DEPARTED:   ['DELAYED', 'COMPLETED'], // COMPLETED gated by direction, see below
  ARRIVING:   ['DELAYED', 'COMPLETED'], // legacy only — drivers can no longer move INTO this
  QUEUED:     [], // only ever changed by the dispatcher (assign / promotion), never by the driver
  DELAYED:    ['BOARDING', 'DEPARTING', 'DEPARTED', 'COMPLETED'],
  COMPLETED:  [],
  CANCELLED:  [],
};

// Anything that isn't finished yet.
const ACTIVE_STATUSES = ['BOARDING', 'DEPARTING', 'DEPARTED', 'ARRIVING', 'QUEUED', 'DELAYED'];

// Outbound statuses the dispatcher's check-in scan accepts.
const CHECK_IN_STATUSES = ['DEPARTED', 'ARRIVING'];

const DISPATCH_ROLES = ['DISPATCHER', 'ADMIN'];

const TRIP_INCLUDE = {
  driver: { select: { id: true, name: true, contactNumber: true, contactNumbers: true } },
  route:  true,
  van:    { include: { cooperative: true } },
  queueCooperative: true,
};

// GPS ingestion limits
const MAX_TRIPS_PER_FIX = 10;
const MAX_BATCH_FIXES   = 50;

// ─── Small helpers ─────────────────────────────────────────────────────────────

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
    if (!io) return;
    io.emit(event, payload);
  } catch (err) {
    console.error(`[socket emit:${event}]`, err);
  }
}

function handleError(res, error, context, fallbackMessage = 'Internal server error.') {
  if (error instanceof HttpError) {
    return res.status(error.statusCode).json({ error: error.message });
  }
  console.error(`[${context}]`, error);
  return res.status(500).json({ error: fallbackMessage });
}

// Only dispatchers and admins may manage terminal queues. (If the auth
// middleware does not put a role on req.user, the route's own role guard is
// what protects these endpoints.)
function assertDispatcher(req) {
  const role = req.user?.role;
  if (role && !DISPATCH_ROLES.includes(role)) {
    throw new HttpError(403, 'Only a dispatcher can manage terminal queues.');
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
  } catch (err) {
    console.error('[broadcastStartTracking]', err);
  }
}

function broadcastStopTracking(tripId, driverId) {
  try {
    const io = getIo();
    if (!io || !driverId) return;
    io.to(`driver:${driverId}`).emit('stop_tracking', { tripId });
  } catch (err) {
    console.error('[broadcastStopTracking]', err);
  }
}

// Serialises concurrent start requests for the same driver (double-taps,
// retries) so the duplicate-trip check below can't be raced.
async function lockDriver(tx, driverId) {
  await tx.$executeRaw`SELECT pg_advisory_xact_lock(hashtext(${String(driverId)}))`;
}

// Serialises changes to ONE terminal queue so two assignments can't both
// grab the same free boarding slot.
async function lockQueue(tx, cooperativeId) {
  await tx.$executeRaw`SELECT pg_advisory_xact_lock(hashtext(${`queue:${cooperativeId}`}))`;
}

// A driver may run several trips at once, but only ONE per municipality
// (origin) / route — just like a real driver can't leave the same town twice.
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

// Sets the van back to IDLE only when it has no other unfinished trips.
async function releaseVanIfFree(tx, vanId, finishedTripId) {
  const stillActive = await tx.trip.count({
    where: { vanId, id: { not: finishedTripId }, status: { in: ACTIVE_STATUSES } },
  });
  if (stillActive === 0) {
    await tx.van.update({ where: { id: vanId }, data: { status: 'IDLE' } });
  }
}

// A RETURN trip that has been scanned in but not yet put into a queue.
const isPendingQueue = (trip) =>
  trip.direction === 'RETURN' && trip.status === 'QUEUED' && !trip.queueCooperativeId;

// Which queue a trip belongs to. Falls back to the van's own cooperative for
// trips that were already boarding before queues became a dispatcher choice.
const laneIdOf = (trip) => trip.queueCooperativeId ?? trip.van?.cooperativeId ?? null;

// Promotes the longest-waiting QUEUED trip in ONE queue into BOARDING once
// that queue's terminal boarding slot frees up. Trips that have not been
// assigned to a queue yet are never promoted.
async function promoteNextQueuedTrip(tx, cooperativeId) {
  if (!cooperativeId) return null;

  const stillBoardingAtTerminal = await tx.trip.findFirst({
    where: { status: 'BOARDING', direction: 'RETURN', queueCooperativeId: cooperativeId },
  });
  if (stillBoardingAtTerminal) return null;

  const next = await tx.trip.findFirst({
    where: { status: 'QUEUED', direction: 'RETURN', queueCooperativeId: cooperativeId },
    orderBy: { actualArrival: 'asc' }, // first checked in = first in line
  });
  if (!next) return null;

  const promoted = await tx.trip.update({
    where: { id: next.id },
    data: { status: 'BOARDING' },
    include: TRIP_INCLUDE,
  });

  await tx.tripStatusHistory.create({
    data: { tripId: next.id, status: 'BOARDING' },
  });

  return promoted;
}

// ─── 0. Dispatcher: the terminal — queues, and vans waiting for one ──────────
//
// Returns { lanes, pending, cooperatives }:
//   lanes        one per cooperative queue (including empty ones, so the
//                dispatcher can choose them), each with the vans waiting for
//                their exit scan (`departing`), the van boarding now
//                (`boarding`) and those in line (`queued`, with queuePosition)
//   pending      vans that were scanned in and are waiting to be assigned
//   cooperatives every queue the dispatcher can choose from

export const getTerminalVans = async (req, res) => {
  try {
    const [boardingAtTerminal, departingAtTerminal, queuedAtTerminal, cooperatives] = await Promise.all([
      prisma.trip.findMany({
        where: { status: 'BOARDING', direction: 'RETURN' },
        include: TRIP_INCLUDE,
        orderBy: { scheduledTime: 'desc' },
      }),
      // Vans that tapped "Ready to Depart" on the RETURN leg and are
      // waiting for the dispatcher's exit scan.
      prisma.trip.findMany({
        where: { status: 'DEPARTING', direction: 'RETURN' },
        include: TRIP_INCLUDE,
        orderBy: { scheduledTime: 'desc' },
      }),
      prisma.trip.findMany({
        where: { status: 'QUEUED', direction: 'RETURN' },
        include: TRIP_INCLUDE,
        orderBy: { actualArrival: 'asc' },
      }),
      prisma.cooperative.findMany({ orderBy: { name: 'asc' } }),
    ]);

    const lanes = new Map();
    const ensureLane = (id, name) => {
      const key = id ?? 'none';
      if (!lanes.has(key)) {
        lanes.set(key, { cooperativeId: id ?? null, cooperativeName: name, departing: [], boarding: [], queued: [] });
      }
      return lanes.get(key);
    };
    for (const c of cooperatives) ensureLane(c.id, c.name);

    const laneFor = (trip) =>
      ensureLane(laneIdOf(trip), trip.queueCooperative?.name ?? trip.van?.cooperative?.name ?? 'No queue');

    const toEntry = (trip) => ({
      vanId: trip.van.id,
      plateNumber: trip.van.plateNumber,
      capacity: trip.van.capacity,
      homeCooperativeId: trip.van.cooperativeId ?? null,
      driver: trip.driver,
      checkedInAt: trip.actualArrival ?? null,
      trip: {
        id: trip.id,
        status: trip.status,
        routeName: trip.route?.name ?? null,
        origin: trip.route?.origin ?? null,
        destination: trip.route?.destination ?? null,
        availableSeats: trip.availableSeats,
        totalSeats: trip.totalSeats,
      },
    });

    for (const trip of departingAtTerminal) laneFor(trip).departing.push(toEntry(trip));
    for (const trip of boardingAtTerminal) laneFor(trip).boarding.push(toEntry(trip));

    // queuedAtTerminal is ordered earliest-first overall. Vans without a queue
    // are "pending"; the rest are ranked within their own queue.
    const pending = [];
    const rankByLane = new Map();
    for (const trip of queuedAtTerminal) {
      if (isPendingQueue(trip)) {
        pending.push(toEntry(trip));
        continue;
      }
      const lane = laneFor(trip);
      const key = lane.cooperativeId ?? 'none';
      const position = (rankByLane.get(key) ?? 0) + 1;
      rankByLane.set(key, position);
      lane.queued.push({ ...toEntry(trip), queuePosition: position });
    }

    return res.status(200).json({
      lanes: Array.from(lanes.values()).sort((a, b) => a.cooperativeName.localeCompare(b.cooperativeName)),
      pending,
      cooperatives: cooperatives.map((c) => ({ id: c.id, name: c.name })),
    });
  } catch (error) {
    return handleError(res, error, 'getTerminalVans', 'Failed to load vans at the terminal.');
  }
};

// ─── 0a. Dispatcher: assign a scanned-in van to a queue ──────────────────────
//
// PATCH /trips/:id/queue  { cooperativeId }
// Works for a van that was just scanned in and is waiting, and also lets the
// dispatcher move a van that is already waiting in line to a different queue.
// A van that is already BOARDING cannot be moved.

export const assignTripToQueue = async (req, res) => {
  try {
    assertDispatcher(req);

    const { id } = req.params;
    const { cooperativeId } = req.body ?? {};
    const userId = req.user?.id;

    if (!userId) throw new HttpError(401, 'Authentication required.');
    if (typeof cooperativeId !== 'string' || !cooperativeId) {
      throw new HttpError(400, 'cooperativeId is required.');
    }

    const result = await prisma.$transaction(async (tx) => {
      await lockQueue(tx, cooperativeId);

      const trip = await tx.trip.findUnique({
        where: { id },
        include: { van: true },
      });
      if (!trip) throw new HttpError(404, 'Trip not found.');

      if (trip.direction !== 'RETURN' || trip.status !== 'QUEUED') {
        throw new HttpError(
          400,
          trip.status === 'BOARDING'
            ? 'This van is already boarding, so it can no longer be moved to another queue.'
            : 'Only a van that was scanned in at the terminal and is waiting can be assigned to a queue.',
        );
      }

      const cooperative = await tx.cooperative.findUnique({ where: { id: cooperativeId } });
      if (!cooperative) throw new HttpError(404, 'That queue no longer exists.');

      const boardingNow = await tx.trip.findFirst({
        where: { status: 'BOARDING', direction: 'RETURN', queueCooperativeId: cooperativeId, id: { not: id } },
      });
      const nextStatus = boardingNow ? 'QUEUED' : 'BOARDING';

      const updated = await tx.trip.update({
        where: { id },
        data: { status: nextStatus, queueCooperativeId: cooperativeId },
        include: TRIP_INCLUDE,
      });

      await tx.tripStatusHistory.create({
        data: { tripId: id, status: nextStatus, recordedById: userId },
      });

      await tx.qrScanLog.create({
        data: {
          tripId: id,
          vanId: trip.vanId,
          scannedById: userId,
          action: nextStatus === 'BOARDING' ? 'TERMINAL_QUEUE_BOARDING' : 'TERMINAL_QUEUE_QUEUED',
        },
      });

      // Remember the queue as the van's usual cooperative the first time.
      if (!trip.van.cooperativeId) {
        await tx.van.update({ where: { id: trip.vanId }, data: { cooperativeId } });
      }

      let queuePosition = null;
      if (nextStatus === 'QUEUED') {
        const ahead = await tx.trip.count({
          where: {
            status: 'QUEUED',
            direction: 'RETURN',
            queueCooperativeId: cooperativeId,
            id: { not: id },
            actualArrival: { lt: updated.actualArrival ?? new Date() },
          },
        });
        queuePosition = ahead + 1;
      }

      return { trip: updated, queued: nextStatus === 'QUEUED', queuePosition, cooperativeName: cooperative.name };
    });

    emitFleetEvent('trip_status_changed', {
      tripId: result.trip.id,
      status: result.trip.status,
      trip: result.trip,
    });

    const plate = result.trip.van?.plateNumber ?? 'Van';
    const message = result.queued
      ? `${plate} assigned to ${result.cooperativeName}: position ${result.queuePosition} in line.`
      : `${plate} assigned to ${result.cooperativeName}: now boarding for the return trip.`;

    return res.status(200).json({
      message,
      trip: result.trip,
      queued: result.queued,
      queuePosition: result.queuePosition,
    });
  } catch (error) {
    return handleError(res, error, 'assignTripToQueue', 'Failed to assign the van to a queue.');
  }
};

// ─── 0a2. Dispatcher: add a queue (cooperative) ──────────────────────────────

export const createCooperative = async (req, res) => {
  try {
    assertDispatcher(req);

    const name = typeof req.body?.name === 'string' ? req.body.name.trim() : '';
    if (name.length < 2 || name.length > 60) {
      throw new HttpError(400, 'A queue name must be between 2 and 60 characters.');
    }

    const cooperative = await prisma.cooperative.create({ data: { name } });
    return res.status(201).json({ id: cooperative.id, name: cooperative.name });
  } catch (error) {
    if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2002') {
      return res.status(409).json({ error: 'A queue with that name already exists.' });
    }
    return handleError(res, error, 'createCooperative', 'Failed to add the queue.');
  }
};

// ─── 0b. Driver GPS ingestion (HTTP path) ────────────────────────────────────
//
// Accepts EITHER a single fix:
//   { tripId, lat, lng, speed?, accuracy?, heading?, timestamp? }
// OR a batch of buffered fixes (sent after a signal drop while moving):
//   { tripId, fixes: [{ lat, lng, speed?, accuracy?, heading?, timestamp }, ...] }
//
// `tripIds: [...]` may be used instead of / in addition to `tripId` to apply
// the same position to several of the driver's active trips at once.
// `timestamp` is the device's fix time in epoch ms.

function validateFix(f) {
  if (!f || typeof f.lat !== 'number' || typeof f.lng !== 'number' ||
      !Number.isFinite(f.lat) || !Number.isFinite(f.lng)) {
    return 'lat and lng must be numbers.';
  }
  if (f.lat < -90 || f.lat > 90 || f.lng < -180 || f.lng > 180) {
    return 'Coordinates out of range.';
  }
  return null;
}

export const updateDriverLocation = async (req, res) => {
  try {
    const { tripId, tripIds, lat, lng, speed, accuracy, heading, timestamp, fixes } = req.body;
    const userId = req.user?.id;

    if (!userId) return res.status(401).json({ error: 'Authentication required.' });

    const targetIds = Array.from(
      new Set(
        [...(Array.isArray(tripIds) ? tripIds : []), ...(tripId ? [tripId] : [])].filter(
          (id) => typeof id === 'string' && id.length > 0,
        ),
      ),
    );

    if (targetIds.length === 0) return res.status(400).json({ error: 'tripId is required.' });
    if (targetIds.length > MAX_TRIPS_PER_FIX) {
      return res.status(400).json({ error: `Too many trips in one update (max ${MAX_TRIPS_PER_FIX}).` });
    }

    // Build the list of fixes to ingest, oldest first.
    const isBatch = Array.isArray(fixes) && fixes.length > 0;
    let fixList;

    if (isBatch) {
      const sliced = fixes.slice(-MAX_BATCH_FIXES);
      const now = Date.now();
      const candidates = sliced.map((f, i) => ({
        lat: f?.lat,
        lng: f?.lng,
        speed: f?.speed,
        accuracy: f?.accuracy,
        heading: f?.heading,
        // Missing timestamps: spread them 1s apart ending now so order is kept.
        timestamp: Number.isFinite(f?.timestamp) ? f.timestamp : now - (sliced.length - 1 - i) * 1000,
      }));
      const valid = candidates.filter((f) => !validateFix(f));
      if (valid.length === 0) {
        return res.status(400).json({ error: validateFix(candidates[0]) ?? 'No valid fixes supplied.' });
      }
      fixList = valid.sort((a, b) => a.timestamp - b.timestamp);
    } else {
      const single = { lat, lng, speed, accuracy, heading, timestamp };
      const err = validateFix(single);
      if (err) return res.status(400).json({ error: err });
      fixList = [single];
    }

    const trips = await prisma.trip.findMany({
      where: { id: { in: targetIds } },
      select: { id: true, driverId: true, status: true },
    });

    if (trips.length !== targetIds.length) return res.status(404).json({ error: 'Trip not found.' });
    if (trips.some((t) => t.driverId !== userId)) {
      return res.status(403).json({ error: 'You are not the driver of this trip.' });
    }

    const activeTrips = trips.filter((t) => t.status !== 'COMPLETED' && t.status !== 'CANCELLED');
    if (activeTrips.length === 0) {
      return res.status(400).json({ error: 'Trip is no longer active.' });
    }

    const results = [];
    let firstEntry = null;

    for (const t of activeTrips) {
      let acceptedEntry = null;
      let lastReason = null;
      let currentEntry = null;

      for (const fix of fixList) {
        const r = ingestLocation(t.id, fix);
        currentEntry = r.entry ?? currentEntry;
        if (r.accepted) acceptedEntry = r.entry;
        else lastReason = r.reason;
      }

      // Broadcast once per trip — the newest accepted position.
      if (acceptedEntry) {
        try {
          const io = getIo();
          io?.to('map').emit('van_moved', { tripId: t.id, ...acceptedEntry });
        } catch (err) {
          console.error('[updateDriverLocation emit]', err);
        }
      }

      results.push({
        tripId: t.id,
        accepted: !!acceptedEntry,
        reason: acceptedEntry ? null : lastReason,
      });

      if (!firstEntry) firstEntry = currentEntry;
    }

    return res.status(200).json({
      ok: true,
      entry: firstEntry,
      accepted: results.some((r) => r.accepted),
      results,
      serverTime: Date.now(),
    });
  } catch (error) {
    return handleError(res, error, 'updateDriverLocation', 'Failed to record location.');
  }
};

// ─── 0c. Driver: persist seat counts on the trip ─────────────────────────────

export const updateTripSeats = async (req, res) => {
  try {
    const { id } = req.params;
    const { availableSeats, totalSeats } = req.body;
    const userId = req.user?.id;

    if (!userId) return res.status(401).json({ error: 'Authentication required.' });
    if (typeof availableSeats !== 'number' || typeof totalSeats !== 'number') {
      return res.status(400).json({ error: 'availableSeats and totalSeats must be numbers.' });
    }
    if (totalSeats < 1 || totalSeats > 100) {
      return res.status(400).json({ error: 'totalSeats must be between 1 and 100.' });
    }
    if (availableSeats < 0 || availableSeats > totalSeats) {
      return res.status(400).json({ error: 'availableSeats must be between 0 and totalSeats.' });
    }

    const trip = await prisma.trip.findUnique({
      where: { id },
      select: { id: true, driverId: true, status: true },
    });

    if (!trip) return res.status(404).json({ error: 'Trip not found.' });
    if (trip.driverId !== userId) {
      return res.status(403).json({ error: 'You are not the driver of this trip.' });
    }
    if (trip.status === 'COMPLETED' || trip.status === 'CANCELLED') {
      return res.status(400).json({ error: 'Trip is no longer active.' });
    }

    await prisma.trip.update({
      where: { id },
      data: {
        availableSeats: Math.round(availableSeats),
        totalSeats:     Math.round(totalSeats),
      },
    });

    emitFleetEvent('seat_update_broadcast', {
      tripId: id,
      availableSeats: Math.round(availableSeats),
      totalSeats: Math.round(totalSeats),
    });

    return res.status(200).json({
      ok: true,
      availableSeats: Math.round(availableSeats),
      totalSeats: Math.round(totalSeats),
    });
  } catch (error) {
    return handleError(res, error, 'updateTripSeats', 'Failed to save seat counts.');
  }
};

// ─── 1. Update trip status (driver-initiated, both legs) ─────────────────────

export const updateTripStatus = async (req, res) => {
  try {
    const { id }        = req.params;
    const { newStatus } = req.body;
    const userId        = req.user.id;
    let promotedTrip     = null;

    const updatedTrip = await prisma.$transaction(async (tx) => {
      const trip = await tx.trip.findUnique({
        where: { id },
        include: { van: { select: { cooperativeId: true } } },
      });
      if (!trip) throw new HttpError(404, 'Trip not found.');

      if (newStatus === 'ARRIVING') {
        throw new HttpError(400, 'The "arriving" step has been removed. The dispatcher checks vans in at the terminal.');
      }

      const allowed = VALID_TRANSITIONS[trip.status] ?? [];
      if (!allowed.includes(newStatus)) {
        throw new HttpError(
          400,
          `Invalid transition. Cannot move from ${trip.status} to ${newStatus}.`,
        );
      }

      // A trip can only be COMPLETED on its RETURN leg — the OUTBOUND leg
      // must go through the dispatcher's QR check-in instead.
      if (newStatus === 'COMPLETED' && trip.direction !== 'RETURN') {
        throw new HttpError(
          400,
          'This van must be checked in by the dispatcher at the terminal before the trip can continue.',
        );
      }

      // Leaving the terminal on the RETURN leg must be confirmed by the
      // dispatcher's QR scan (see handleQrScan), not by the driver.
      if (newStatus === 'DEPARTED' && trip.direction === 'RETURN') {
        throw new HttpError(
          400,
          'Leaving the terminal must be confirmed by the dispatcher scanning your QR code.',
        );
      }

      const updated = await tx.trip.update({
        where:   { id },
        data:    { status: newStatus },
        include: TRIP_INCLUDE,
      });

      await tx.tripStatusHistory.create({
        data: { tripId: id, status: newStatus, recordedById: userId },
      });

      // The van only becomes IDLE when its LAST active trip is finished.
      if (newStatus === 'COMPLETED' || newStatus === 'CANCELLED') {
        await releaseVanIfFree(tx, trip.vanId, id);
      }

      // Leaving the queue's BOARDING slot (RETURN leg) frees it up —
      // advance whichever van in the SAME queue has been waiting longest.
      if (trip.status === 'BOARDING' && trip.direction === 'RETURN' && newStatus !== 'BOARDING') {
        promotedTrip = await promoteNextQueuedTrip(tx, trip.queueCooperativeId ?? trip.van.cooperativeId);
      }

      return updated;
    });

    emitFleetEvent('trip_status_changed', {
      tripId: updatedTrip.id,
      status: updatedTrip.status,
      trip:   updatedTrip,
    });

    if (updatedTrip.status === 'COMPLETED' || updatedTrip.status === 'CANCELLED') {
      clearTripLocation(updatedTrip.id);
      broadcastStopTracking(updatedTrip.id, updatedTrip.driverId);
      emitFleetEvent('trip_removed', { tripId: updatedTrip.id });
    }

    if (promotedTrip) {
      emitFleetEvent('trip_status_changed', {
        tripId: promotedTrip.id,
        status: promotedTrip.status,
        trip:   promotedTrip,
      });
    }

    return res.status(200).json({ message: 'Status updated', trip: withVanQrToken(updatedTrip) });
  } catch (error) {
    return handleError(res, error, 'updateTripStatus', 'Failed to update trip status.');
  }
};

// ─── 2. QR scan handler — the two terminal checkpoints ───────────────────────
//
// CHECK-IN — a van on its OUTBOUND leg has left its municipality (DEPARTED,
//   or legacy ARRIVING). Scanning it records that it reached the terminal.
//   The van now WAITS (status QUEUED, no queue yet): it is the dispatcher who
//   chooses which cooperative's queue it joins (assignTripToQueue).
//
// EXIT — a van on its RETURN leg has tapped "Ready to Depart" (DEPARTING).
//   Scanning it confirms it physically left the terminal: DEPARTED, and the
//   actual departure time is recorded.
//
// A van may have several active trips. The scan picks the scannable one
// automatically (exit scans first, then the oldest outbound trip). The app
// may send an optional `tripId` to choose a specific trip.

const isExitScannable = (t) => t.direction === 'RETURN' && t.status === 'DEPARTING';
const isCheckInScannable = (t) => t.direction === 'OUTBOUND' && CHECK_IN_STATUSES.includes(t.status);

export const handleQrScan = async (req, res) => {
  try {
    const { qrToken, tripId: requestedTripId } = req.body;
    const userId = req.user.id;

    if (!qrToken) return res.status(400).json({ error: 'qrToken is required.' });

    const vanId = verifyVanQrToken(qrToken);
    if (!vanId) return res.status(400).json({ error: 'Invalid or unrecognized QR code.' });

    const result = await prisma.$transaction(async (tx) => {
      const van = await tx.van.findUnique({
        where: { id: vanId },
        include: { cooperative: true },
      });
      if (!van) throw new HttpError(404, 'This QR code refers to a van that no longer exists.');

      const activeTrips = await tx.trip.findMany({
        where: { vanId, status: { notIn: ['COMPLETED', 'CANCELLED'] } },
        orderBy: { scheduledTime: 'desc' },
      });

      if (activeTrips.length === 0) {
        throw new HttpError(400, `${van.plateNumber} has no active trip right now.`);
      }

      let trip;
      if (requestedTripId) {
        trip = activeTrips.find((t) => t.id === requestedTripId);
        if (!trip) throw new HttpError(400, `That trip is not active for ${van.plateNumber}.`);
      } else {
        trip =
          activeTrips.find(isExitScannable) ??
          activeTrips
            .filter(isCheckInScannable)
            .sort((a, b) => new Date(a.scheduledTime) - new Date(b.scheduledTime))[0] ??
          activeTrips[0];
      }

      // ── EXIT scan: RETURN leg, driver is ready to leave the terminal ──
      if (isExitScannable(trip)) {
        const departed = await tx.trip.update({
          where: { id: trip.id },
          data: { status: 'DEPARTED', actualDeparture: new Date() },
          include: TRIP_INCLUDE,
        });

        await tx.tripStatusHistory.create({
          data: { tripId: trip.id, status: 'DEPARTED', recordedById: userId },
        });

        await tx.qrScanLog.create({
          data: {
            tripId: trip.id,
            vanId,
            scannedById: userId,
            action: 'TERMINAL_EXIT_DEPARTED',
          },
        });

        return { kind: 'EXIT', trip: departed, needsQueue: false };
      }

      // ── CHECK-IN scan: OUTBOUND leg, van has reached the terminal ──
      if (!isCheckInScannable(trip)) {
        const hint =
          trip.direction === 'RETURN'
            ? trip.status === 'QUEUED'
              ? trip.queueCooperativeId
                ? `${van.plateNumber} already checked in and is waiting in a queue.`
                : `${van.plateNumber} already checked in and is waiting for you to assign it to a queue.`
              : trip.status === 'BOARDING'
                ? `${van.plateNumber} is still boarding — ask the driver to tap "Ready to Depart" first.`
                : `${van.plateNumber} has already left the terminal — no scan needed.`
            : trip.status === 'BOARDING'
              ? `${van.plateNumber} is still boarding — ask the driver to mark "Ready to Depart" first.`
              : trip.status === 'DEPARTING'
                ? `${van.plateNumber} hasn't left its municipality yet.`
                : `${van.plateNumber} isn't ready to be checked in yet (currently ${trip.status.toLowerCase()}).`;
        throw new HttpError(400, hint);
      }

      // The van is at the terminal now, waiting for the dispatcher to choose its queue.
      const updated = await tx.trip.update({
        where: { id: trip.id },
        data: {
          status: 'QUEUED',
          direction: 'RETURN',
          queueCooperativeId: null,
          actualArrival: trip.actualArrival ?? new Date(),
        },
        include: TRIP_INCLUDE,
      });

      await tx.tripStatusHistory.create({
        data: { tripId: trip.id, status: 'QUEUED', recordedById: userId },
      });

      await tx.qrScanLog.create({
        data: {
          tripId: trip.id,
          vanId,
          scannedById: userId,
          action: 'TERMINAL_CHECK_IN',
        },
      });

      return { kind: 'CHECK_IN', trip: updated, needsQueue: true };
    });

    emitFleetEvent('trip_status_changed', {
      tripId: result.trip.id,
      status: result.trip.status,
      trip: result.trip,
    });

    const plate = result.trip.van?.plateNumber ?? 'Van';
    const dest  = result.trip.route?.origin ?? 'its municipality';
    const message =
      result.kind === 'EXIT'
        ? `${plate} cleared to leave — departed for ${dest}.`
        : `${plate} checked in. Choose which queue it joins.`;

    return res.status(200).json({
      message,
      kind: result.kind,
      trip: result.trip,
      needsQueue: result.needsQueue,
      homeCooperativeId: result.trip.van?.cooperativeId ?? null,
    });
  } catch (error) {
    return handleError(res, error, 'handleQrScan', 'Failed to process QR scan.');
  }
};

// ─── 3. Driver's own active trips ─────────────────────────────────────────────

export const getMyTrips = async (req, res) => {
  try {
    const driverId = req.user.id;

    const trips = await prisma.trip.findMany({
      where: { driverId, status: { notIn: ['COMPLETED', 'CANCELLED'] } },
      include: TRIP_INCLUDE,
      orderBy: { scheduledTime: 'desc' },
    });

    return res.status(200).json(trips.map(withVanQrToken));
  } catch (error) {
    return handleError(res, error, 'getMyTrips', 'Failed to fetch assigned trips.');
  }
};

// ─── 4. Driver self-starts the outbound leg ──────────────────────────────────

export const selfStartTrip = async (req, res) => {
  try {
    const { origin, destination, routeName } = req.body;

    if (!origin || !destination || !routeName) {
      return res.status(400).json({ error: 'origin, destination, and routeName are all required.' });
    }

    const driverUserId = req.user.id;

    const driverWithVan = await prisma.user.findUnique({
      where: { id: driverUserId },
      include: { assignedVan: true },
    });

    if (!driverWithVan?.assignedVan) {
      return res.status(400).json({
        error: 'Your account is not assigned to a van. Contact the dispatcher.',
      });
    }

    const van = driverWithVan.assignedVan;

    if (van.status === 'MAINTENANCE') {
      return res.status(400).json({
        error: `Van ${van.plateNumber} is under maintenance. Contact the dispatcher.`,
      });
    }

    const newTrip = await prisma.$transaction(async (tx) => {
      await lockDriver(tx, driverUserId);

      let route = await tx.route.findFirst({ where: { name: routeName } });

      if (!route) {
        try {
          route = await tx.route.create({ data: { name: routeName, origin, destination } });
        } catch (err) {
          if (err instanceof Prisma.PrismaClientKnownRequestError && err.code === 'P2002') {
            route = await tx.route.findFirst({ where: { name: routeName } });
          } else {
            throw err;
          }
        }
      }

      if (!route) throw new HttpError(500, 'Failed to resolve route for this trip.');

      // One active trip per municipality/route — but several at once overall.
      await assertNoDuplicateActiveTrip(tx, driverUserId, route);

      const vanClaim = await tx.van.updateMany({
        where: { id: van.id, status: { in: ['IDLE', 'ON_TRIP'] } },
        data:  { status: 'ON_TRIP' },
      });

      if (vanClaim.count === 0) {
        throw new HttpError(400, `Van ${van.plateNumber} is under maintenance. Contact the dispatcher.`);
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
          totalSeats:     van.capacity,
        },
        include: TRIP_INCLUDE,
      });
    });

    emitFleetEvent('trip_dispatched', { trip: newTrip });
    emitFleetEvent('trip_status_changed', {
      tripId: newTrip.id,
      status: newTrip.status,
      trip:   newTrip,
    });

    broadcastStartTracking(newTrip);

    return res.status(201).json(withVanQrToken(newTrip));
  } catch (error) {
    return handleError(res, error, 'selfStartTrip', 'An unexpected error occurred while starting your trip. Please try again.');
  }
};

// ─── 5. Dispatcher: fetch available resources ─────────────────────────────────

export const getDispatchResources = async (req, res) => {
  try {
    const [routes, vans, drivers] = await Promise.all([
      prisma.route.findMany({ orderBy: { name: 'asc' } }),
      // Vans already out on a trip can take another one (different municipality).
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

// ─── 6. Dispatcher: create an outbound trip directly ─────────────────────────

export const createTrip = async (req, res) => {
  try {
    const { routeId, vanId, driverId } = req.body;

    if (!routeId || !vanId || !driverId) {
      return res.status(400).json({ error: 'routeId, vanId, and driverId are all required.' });
    }

    const trip = await prisma.$transaction(async (tx) => {
      await lockDriver(tx, driverId);

      const route = await tx.route.findUnique({ where: { id: routeId } });
      if (!route) throw new HttpError(400, 'Dispatch failed: route not found.');

      const van = await tx.van.findUnique({ where: { id: vanId } });
      if (!van) throw new HttpError(400, 'Dispatch failed: van not found.');
      if (van.status === 'MAINTENANCE') {
        throw new HttpError(400, 'Dispatch failed: this van is under maintenance.');
      }

      // A driver can be on several trips at once, but not twice from the
      // same municipality/route.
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
          totalSeats:     van.capacity ?? 14,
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

    return res.status(201).json({ message: 'Trip successfully dispatched!', trip });
  } catch (error) {
    return handleError(res, error, 'createTrip', 'Failed to dispatch trip.');
  }
};

// ─── 7. Public live trips (WITH last known GPS fix) ───────────────────────────

export const getLiveTrips = async (req, res) => {
  try {
    const activeTrips = await prisma.trip.findMany({
      where: { status: { notIn: ['COMPLETED', 'CANCELLED'] } },
      include: TRIP_INCLUDE,
      orderBy: { scheduledTime: 'desc' },
    });

    const withLive = activeTrips.map((trip) => ({
      ...trip,
      liveLocation: getLiveLocation(trip.id),
    }));

    return res.status(200).json(withLive);
  } catch (error) {
    console.error('[getLiveTrips]', error);
    return res.status(500).json({ error: 'Failed to fetch live dispatch data.' });
  }
};
