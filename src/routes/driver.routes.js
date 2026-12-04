
// src/routes/driver.routes.js

import express from 'express';

import {
  registerDriver,
  getRegistrationOptions,
  getMyContactNumbers,
  updateMyContactNumbers,
} from '../controllers/driver.controller.js';

import { handleLicenseUpload } from '../middleware/upload.middleware.js';

import {
  requireAuth,
  requireRoles,
} from '../middleware/auth.middleware.js';

const router = express.Router();

// =====================================================
// PUBLIC: REGISTRATION OPTIONS
// =====================================================

router.get(
  '/registration-options',
  getRegistrationOptions
);

// =====================================================
// PUBLIC: DRIVER REGISTRATION
// =====================================================

router.post(
  '/register',
  handleLicenseUpload,
  registerDriver
);

// =====================================================
// DRIVER: GET OWN CONTACT NUMBERS
// =====================================================

router.get(
  '/me/contact-numbers',
  requireAuth,
  requireRoles(['DRIVER']),
  getMyContactNumbers
);

// =====================================================
// DRIVER: UPDATE OWN CONTACT NUMBERS
// =====================================================

router.patch(
  '/me/contact-numbers',
  requireAuth,
  requireRoles(['DRIVER']),
  updateMyContactNumbers
);

export default router;
