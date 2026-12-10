// src/routes/admin.routes.js

import express from 'express';

import {
  getSystemStats,
  getAdminMetrics,
  createUser,
  updateUser,
  deleteUser,
  createVan,
  updateVan,
  deleteVan,
  getAuditLogs,
  getPendingDrivers,
  approveDriver,
  rejectDriver,
  getMunicipalities,
  getCooperatives,
  createCooperative,
  updateCooperative,
} from '../controllers/admin.controller.js';

import {
  requireAuth,
  requireRoles,
} from '../middleware/auth.middleware.js';

const router = express.Router();

// Protect every admin endpoint.
router.use(requireAuth);
router.use(requireRoles(['ADMIN']));

// Dashboard and operational metrics
router.get('/dashboard', getSystemStats);
router.get('/metrics', getAdminMetrics);

// Staff and users
router.post('/users', createUser);
router.patch('/users/:id', updateUser);
router.delete('/users/:id', deleteUser);

// Driver applications
router.get('/drivers/pending', getPendingDrivers);
router.patch('/drivers/:id/approve', approveDriver);
router.patch('/drivers/:id/reject', rejectDriver);

// Fleet and vans
router.post('/vans', createVan);
router.patch('/vans/:id', updateVan);
router.delete('/vans/:id', deleteVan);

// Cooperative management
router.get('/municipalities', getMunicipalities);
router.get('/cooperatives', getCooperatives);
router.post('/cooperatives', createCooperative);
router.patch('/cooperatives/:id', updateCooperative);

// Audit trail
router.get('/audit-logs', getAuditLogs);

export default router;
