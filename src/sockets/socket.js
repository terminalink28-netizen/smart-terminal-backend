// src/sockets/socket.js

import { Server } from 'socket.io';
import jwt from 'jsonwebtoken';
import pg from 'pg';
import { PrismaClient } from '@prisma/client';
import { PrismaPg } from '@prisma/adapter-pg';
import {
  getLiveLocationsSnapshot,
  ingestLocation,
  clearLiveLocations,
  clearTripLocation,
} from '../liveLocations.js';

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const adapter = new PrismaPg(pool);
const prisma = new PrismaClient({ adapter });

let io = null;

const allowedOrigins = [
  'http://localhost:3000',
  'http://localhost:5173',
  'https://smart-terminal-frontend.vercel.app',
];

function readCookie(cookieHeader, name) {
  if (!cookieHeader) return null;

  for (const item of cookieHeader.split(';')) {
    const separator = item.indexOf('=');
    if (separator < 0) continue;

    const key = item.slice(0, separator).trim();
    if (key !== name) continue;

    const value = item.slice(separator + 1).trim();
    try {
      return decodeURIComponent(value);
    } catch {
      return value;
    }
  }

  return null;
}

function getHandshakeToken(socket) {
  const authToken = socket.handshake.auth?.token;
  if (typeof authToken === 'string' && authToken.trim()) {
    return authToken.trim();
  }

  const authorization = socket.handshake.headers?.authorization;
  if (typeof authorization === 'string') {
    const match = authorization.match(/^Bearer\s+(.+)$/i);
    if (match?.[1]) return match[1].trim();
  }

  return readCookie(socket.handshake.headers?.cookie, 'token');
}

function finiteCoordinate(value, min, max) {
  return (
    typeof value === 'number' &&
    Number.isFinite(value) &&
    value >= min &&
    value <= max
  );
}

export function initializeSockets(httpServer) {
  io = new Server(httpServer, {
    cors: {
      origin: allowedOrigins,
      credentials: true,
    },
  });

  // Public tracking/map connections may connect without a token.
  // If a token is supplied, it must be valid; invalid tokens are rejected.
  io.use(async (socket, next) => {
    const token = getHandshakeToken(socket);

    if (!token) {
      socket.data.user = null;
      return next();
    }

    try {
      if (!process.env.JWT_SECRET) {
        return next(new Error('Socket authentication is not configured.'));
      }

      const decoded = jwt.verify(token, process.env.JWT_SECRET);
      const userId = decoded?.id ?? decoded?.userId ?? decoded?.sub;

      if (typeof userId !== 'string' || !userId) {
        return next(new Error('Invalid authentication token.'));
      }

      // Verify the account still exists and is active. Do not rely only on
      // the role or user ID supplied in the browser's handshake payload.
      const user = await prisma.user.findUnique({
        where: { id: userId },
        select: {
          id: true,
          role: true,
          isActive: true,
        },
      });

      if (!user || !user.isActive) {
        return next(new Error('Account is inactive or no longer exists.'));
      }

      socket.data.user = {
        id: user.id,
        role: String(user.role).toUpperCase(),
      };

      return next();
    } catch (error) {
      console.warn('[socket auth rejected]', error?.message);
      return next(new Error('Socket authentication failed.'));
    }
  });

  io.on('connection', (socket) => {
    // ----------------------------------------------------
    // Public map subscribers
    // ----------------------------------------------------
    socket.on('subscribe_to_map', () => {
      socket.join('map');
      socket.emit('initial_locations', getLiveLocationsSnapshot());
    });

    // ----------------------------------------------------
    // Driver registration
    // ----------------------------------------------------
    // Ignore any client-supplied userId. The room is derived exclusively
    // from the verified JWT identity stored by the middleware above.
    socket.on('register_driver', () => {
      const user = socket.data.user;

      if (!user || user.role !== 'DRIVER') return;
      socket.join(`driver:${user.id}`);
    });

    // ----------------------------------------------------
    // Authenticated driver GPS streaming
    // ----------------------------------------------------
    socket.on('driver_location', async (payload = {}) => {
      try {
        const user = socket.data.user;

        if (!user || user.role !== 'DRIVER') return;

        const {
          tripId,
          lat,
          lng,
          speed,
          accuracy,
          heading,
          timestamp,
        } = payload;

        if (
          typeof tripId !== 'string' ||
          !tripId.trim() ||
          !finiteCoordinate(lat, -90, 90) ||
          !finiteCoordinate(lng, -180, 180)
        ) {
          return;
        }

        // A socket cannot publish GPS for another driver's trip.
        const ownedActiveTrip = await prisma.trip.findFirst({
          where: {
            id: tripId,
            driverId: user.id,
            status: {
              notIn: ['COMPLETED', 'CANCELLED'],
            },
          },
          select: { id: true },
        });

        if (!ownedActiveTrip) return;

        const { entry, accepted } = ingestLocation(tripId, {
          lat,
          lng,
          speed,
          accuracy,
          heading,
          timestamp,
        });

        if (!accepted || !entry) return;

        io.to('map').emit('van_moved', {
          tripId,
          ...entry,
        });
      } catch (error) {
        console.error('[socket driver_location]', error);
      }
    });

    // A driver may stop sharing without ending the trip. Validate ownership
    // from the JWT, clear only that driver's unfinished trips, and notify
    // public maps so the marker is removed while its trip record remains.
    socket.on('driver_location_stopped', async (payload = {}) => {
      try {
        const user = socket.data.user;
        if (!user || user.role !== 'DRIVER') return;

        const requestedIds = Array.isArray(payload.tripIds)
          ? [...new Set(payload.tripIds.filter((id) => typeof id === 'string' && id.trim()))].slice(0, 10)
          : [];
        if (!requestedIds.length) return;

        const ownedTrips = await prisma.trip.findMany({
          where: {
            id: { in: requestedIds },
            driverId: user.id,
            status: { notIn: ['COMPLETED', 'CANCELLED'] },
          },
          select: { id: true },
        });

        for (const trip of ownedTrips) {
          clearTripLocation(trip.id);
          io.to('map').emit('van_location_removed', {
            tripId: trip.id,
            removedAt: Date.now(),
          });
        }
      } catch (error) {
        console.error('[socket driver_location_stopped]', error);
      }
    });

    // ----------------------------------------------------
    // Driver ETA broadcasts
    // ----------------------------------------------------
    // ETA is informational only. The authenticated driver can publish an ETA
    // only for their own unfinished trip. Seat counts and trip statuses are
    // intentionally NOT accepted from client socket events.
    // ----------------------------------------------------
    socket.on('eta_update', async (payload = {}) => {
      try {
        const user = socket.data.user;
        if (!user || user.role !== 'DRIVER') return;

        const { tripId, eta, departureTime, delayMinutes } = payload;

        if (typeof tripId !== 'string' || !tripId.trim()) return;
        if (typeof eta !== 'string' || !Number.isFinite(Date.parse(eta))) return;

        const trip = await prisma.trip.findFirst({
          where: {
            id: tripId,
            driverId: user.id,
            status: { notIn: ['COMPLETED', 'CANCELLED'] },
          },
          select: { id: true },
        });

        if (!trip) return;

        const safeDelay =
          typeof delayMinutes === 'number' && Number.isFinite(delayMinutes)
            ? Math.max(0, Math.min(1440, Math.round(delayMinutes)))
            : 0;

        const safeDeparture =
          typeof departureTime === 'string' &&
          Number.isFinite(Date.parse(departureTime))
            ? new Date(departureTime).toISOString()
            : null;

        io.to('map').emit('eta_update', {
          tripId,
          eta: new Date(eta).toISOString(),
          departureTime: safeDeparture,
          delayMinutes: safeDelay,
        });
      } catch (error) {
        console.error('[socket eta_update]', error);
      }
    });

    socket.on('disconnect', () => {
      // Socket.IO automatically removes this socket from its rooms.
    });
  });

  return io;
}

export function getIo() {
  return io;
}

export { clearLiveLocations };
