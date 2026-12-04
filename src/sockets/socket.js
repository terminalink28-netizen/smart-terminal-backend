// src/sockets/socket.js

import { Server } from 'socket.io';

import {
  getLiveLocationsSnapshot,
  ingestLocation,
  clearLiveLocations,
} from '../liveLocations.js';

let io = null;

const allowedOrigins = [
  'http://localhost:3000',
  'http://localhost:5173',
  'https://smart-terminal-frontend.vercel.app',
];

export function initializeSockets(httpServer) {
  io = new Server(httpServer, {
    cors: {
      origin: allowedOrigins,
      credentials: true,
    },
  });

  io.on('connection', (socket) => {
    // ----------------------------------------------------
    // Public map subscribers
    // ----------------------------------------------------
    // The dispatcher, driver, and public tracking pages
    // subscribe here. They receive an initial snapshot and
    // then receive accepted GPS updates.
    //
    // Seat updates and trip status changes are broadcast
    // by the backend controllers after their database
    // operations succeed.
    // ----------------------------------------------------

    socket.on('subscribe_to_map', () => {
      socket.join('map');

      socket.emit(
        'initial_locations',
        getLiveLocationsSnapshot(),
      );
    });

    // ----------------------------------------------------
    // Driver registration
    // ----------------------------------------------------
    // The driver's app joins this room so the backend can
    // send start_tracking and stop_tracking events.
    // ----------------------------------------------------

    socket.on('register_driver', ({ userId } = {}) => {
      if (
        typeof userId !== 'string' ||
        !userId.trim()
      ) {
        return;
      }

      socket.join(`driver:${userId}`);
    });

    // ----------------------------------------------------
    // Driver GPS streaming
    // ----------------------------------------------------
    // Socket-based GPS streaming. This uses the shared
    // live-location ingestion function, the same store used
    // by the HTTP location endpoint.
    //
    // Only accepted fixes are broadcast to the map room.
    // ----------------------------------------------------

    socket.on('driver_location', (payload = {}) => {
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
        typeof lat !== 'number' ||
        typeof lng !== 'number' ||
        !Number.isFinite(lat) ||
        !Number.isFinite(lng) ||
        lat < -90 ||
        lat > 90 ||
        lng < -180 ||
        lng > 180
      ) {
        return;
      }

      const { entry, accepted } = ingestLocation(
        tripId,
        {
          lat,
          lng,
          speed,
          accuracy,
          heading,
          timestamp,
        },
      );

      if (!accepted || !entry) {
        return;
      }

      io.to('map').emit('van_moved', {
        tripId,
        ...entry,
      });
    });

    socket.on('disconnect', () => {
      // Socket.IO automatically removes disconnected sockets
      // from their rooms.
    });
  });

  return io;
}

export function getIo() {
  return io;
}

export { clearLiveLocations };
