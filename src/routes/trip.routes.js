import express from 'express';
import {
  getLiveTrips,
  getDispatchResources,
  createTrip,
  getMyTrips,
  selfStartTrip,
  updateTripStatus,
  updateTripSeats,
  handleQrScan,
  getTerminalVans,
  updateDriverLocation,
} from '../controllers/trip.controller.js';
import { requireAuth, requireRoles } from '../middleware/auth.middleware.js';

const router = express.Router();

// Public live tracking.
router.get('/live', getLiveTrips);

// Dispatcher/admin operations.
router.get('/dispatch-resources', requireAuth, requireRoles(['ADMIN', 'DISPATCHER']), getDispatchResources);
router.post('/dispatch', requireAuth, requireRoles(['ADMIN', 'DISPATCHER']), createTrip);
router.get('/terminal', requireAuth, requireRoles(['ADMIN', 'DISPATCHER']), getTerminalVans);
router.post('/qr-scan', requireAuth, requireRoles(['ADMIN', 'DISPATCHER']), handleQrScan);

// Driver operations.
router.get('/my-trips', requireAuth, requireRoles(['DRIVER']), getMyTrips);
router.post('/self-start', requireAuth, requireRoles(['DRIVER']), selfStartTrip);
router.post('/location', requireAuth, requireRoles(['DRIVER']), updateDriverLocation);
router.patch('/:id/seats', requireAuth, requireRoles(['DRIVER']), updateTripSeats);
router.patch('/:id/status', requireAuth, requireRoles(['DRIVER']), updateTripStatus);

// Manual queue assignment is deliberately not exposed. Terminal check-in
// uses the cooperative already approved on the van record.

export default router;
