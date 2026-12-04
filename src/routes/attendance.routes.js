import express from 'express';
import { getAttendance, importAttendanceCsv } from '../controllers/attendance.controller.js';
import { requireAuth, requireRoles } from '../middleware/auth.middleware.js';

const router = express.Router();
const dispatcherOrAdmin = [requireAuth, requireRoles(['ADMIN', 'DISPATCHER'])];

router.get('/', ...dispatcherOrAdmin, getAttendance);
router.post('/import', ...dispatcherOrAdmin, importAttendanceCsv);

export default router;
