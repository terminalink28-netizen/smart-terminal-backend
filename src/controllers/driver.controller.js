
// src/controllers/driver.controller.js

import bcrypt from 'bcrypt';
import { PrismaClient } from '@prisma/client';
import pg from 'pg';
import { PrismaPg } from '@prisma/adapter-pg';

const pool = new pg.Pool({
  connectionString: process.env.DATABASE_URL,
});

const adapter = new PrismaPg(pool);
const prisma = new PrismaClient({ adapter });

const PLATE_RE = /^[A-Z0-9\- ]{4,15}$/i;
const PHONE_RE = /^[+\d][\d\s-]{6,14}$/;
const MAX_CONTACT_NUMBERS = 5;

// =====================================================
// DRIVER REGISTRATION
// =====================================================

export const registerDriver = async (req, res) => {
  try {
    const {
      name,
      driverId,
      pin,
      contactNumber,
      plateNumber,
      capacity,
      requestedMunicipalityId,
      requestedCooperativeId,
    } = req.body;

    // -------------------------------------------------
    // REQUIRED FIELDS
    // -------------------------------------------------

    if (
      !name ||
      !driverId ||
      !pin ||
      !contactNumber ||
      !plateNumber ||
      capacity === undefined ||
      capacity === null ||
      !requestedMunicipalityId ||
      !requestedCooperativeId
    ) {
      return res.status(400).json({
        error:
          'Name, Driver ID, PIN, contact number, plate number, capacity, municipality, and preferred cooperative are required.',
      });
    }

    const cleanedName = String(name).trim();
    const cleanedDriverId = String(driverId).trim();
    const cleanedPin = String(pin).trim();
    const normalizedPlate = String(plateNumber)
      .trim()
      .toUpperCase();
    const normalizedPhone = String(contactNumber).trim();

    if (!cleanedName || !cleanedDriverId || !cleanedPin) {
      return res.status(400).json({
        error: 'Name, Driver ID, and PIN cannot be empty.',
      });
    }

    if (cleanedPin.length < 4 || cleanedPin.length > 12) {
      return res.status(400).json({
        error: 'PIN must contain between 4 and 12 characters.',
      });
    }

    // -------------------------------------------------
    // VALIDATE PLATE NUMBER
    // -------------------------------------------------

    if (!PLATE_RE.test(normalizedPlate)) {
      return res.status(400).json({
        error: 'Invalid plate number format.',
      });
    }

    // -------------------------------------------------
    // VALIDATE CONTACT NUMBER
    // -------------------------------------------------

    if (!PHONE_RE.test(normalizedPhone)) {
      return res.status(400).json({
        error: 'Invalid contact number format.',
      });
    }

    // -------------------------------------------------
    // VALIDATE VAN CAPACITY
    // -------------------------------------------------

    const cap = Number(capacity);

    if (!Number.isInteger(cap) || cap < 1 || cap > 30) {
      return res.status(400).json({
        error: 'Capacity must be a whole number between 1 and 30.',
      });
    }

    // -------------------------------------------------
    // VALIDATE DRIVER'S LICENSE PHOTO
    // -------------------------------------------------

    if (!req.file || !req.file.path) {
      return res.status(400).json({
        error: "A photo of your driver's license is required.",
      });
    }

    // -------------------------------------------------
    // VALIDATE MUNICIPALITY
    // -------------------------------------------------

    const municipality = await prisma.municipality.findUnique({
      where: {
        id: String(requestedMunicipalityId).trim(),
      },
      select: {
        id: true,
        name: true,
      },
    });

    if (!municipality) {
      return res.status(400).json({
        error: 'Selected municipality does not exist.',
      });
    }

    // -------------------------------------------------
    // VALIDATE COOPERATIVE
    // It must be active and serve the selected municipality.
    // -------------------------------------------------

    const cooperative = await prisma.cooperative.findFirst({
      where: {
        id: String(requestedCooperativeId).trim(),
        isActive: true,
        municipalities: {
          some: {
            municipalityId: municipality.id,
          },
        },
      },
      select: {
        id: true,
        name: true,
      },
    });

    if (!cooperative) {
      return res.status(400).json({
        error:
          'The selected cooperative is inactive or does not serve your selected municipality.',
      });
    }

    // -------------------------------------------------
    // CHECK EXISTING DRIVER ID
    // -------------------------------------------------

    const existingDriverId = await prisma.user.findUnique({
      where: {
        driverId: cleanedDriverId,
      },
    });

    if (existingDriverId) {
      return res.status(409).json({
        error: 'That Driver ID is already registered.',
      });
    }

    // -------------------------------------------------
    // CHECK EXISTING VAN PLATE
    // -------------------------------------------------

    const existingPlate = await prisma.van.findUnique({
      where: {
        plateNumber: normalizedPlate,
      },
    });

    if (existingPlate) {
      return res.status(409).json({
        error: 'That plate number is already registered.',
      });
    }

    // -------------------------------------------------
    // HASH PIN
    // -------------------------------------------------

    const pinHash = await bcrypt.hash(cleanedPin, 10);

    // -------------------------------------------------
    // CREATE VAN AND DRIVER
    // -------------------------------------------------

    const newDriver = await prisma.$transaction(async (tx) => {
      // IMPORTANT:
      // Do not assign cooperativeId here.
      // The actual cooperative is assigned by an admin
      // after reviewing and approving the application.

      const van = await tx.van.create({
        data: {
          plateNumber: normalizedPlate,
          capacity: cap,
          status: 'IDLE',
          cooperativeId: null,
        },
      });

      return tx.user.create({
        data: {
          name: cleanedName,
          role: 'DRIVER',
          driverId: cleanedDriverId,

          contactNumber: normalizedPhone,
          contactNumbers: [normalizedPhone],

          pinHash,

          licensePhotoUrl: req.file.path,

          assignedVanId: van.id,

          requestedMunicipalityId: municipality.id,
          requestedCooperativeId: cooperative.id,

          isActive: true,
          approvalStatus: 'PENDING',
        },

        select: {
          id: true,
          name: true,
          driverId: true,
          role: true,

          contactNumber: true,
          contactNumbers: true,

          licensePhotoUrl: true,

          approvalStatus: true,

          requestedMunicipality: {
            select: {
              id: true,
              name: true,
            },
          },

          requestedCooperative: {
            select: {
              id: true,
              name: true,
            },
          },

          createdAt: true,

          assignedVan: {
            select: {
              id: true,
              plateNumber: true,
              capacity: true,
              cooperativeId: true,
            },
          },
        },
      });
    });

    return res.status(201).json({
      success: true,

      message:
        'Registration submitted successfully. An administrator will review your application and confirm your cooperative assignment.',

      driver: newDriver,
    });
  } catch (error) {
    console.error('[Driver Registration Error]', error);

    if (error.code === 'P2002') {
      return res.status(409).json({
        error: 'Driver ID or plate number is already registered.',
      });
    }

    if (error.code === 'P2003') {
      return res.status(400).json({
        error: 'Invalid municipality, cooperative, or related record.',
      });
    }

    return res.status(500).json({
      error: 'Failed to submit registration.',
    });
  }
};

// =====================================================
// GET DRIVER CONTACT NUMBERS
// =====================================================

export const getMyContactNumbers = async (req, res) => {
  try {
    const user = await prisma.user.findUnique({
      where: {
        id: req.user.id,
      },

      select: {
        contactNumber: true,
        contactNumbers: true,
      },
    });

    if (!user) {
      return res.status(404).json({
        error: 'Driver not found.',
      });
    }

    // Prefer the array.
    // Fall back to the old singular field for legacy accounts.

    let numbers = Array.isArray(user.contactNumbers)
      ? user.contactNumbers
      : [];

    if (numbers.length === 0 && user.contactNumber) {
      numbers = [user.contactNumber];
    }

    return res.status(200).json({
      contactNumbers: numbers,
    });
  } catch (error) {
    console.error('[getMyContactNumbers]', error);

    return res.status(500).json({
      error: 'Failed to load contact numbers.',
    });
  }
};

// =====================================================
// UPDATE DRIVER CONTACT NUMBERS
// =====================================================

export const updateMyContactNumbers = async (req, res) => {
  try {
    const { contactNumbers } = req.body;

    if (!Array.isArray(contactNumbers)) {
      return res.status(400).json({
        error: 'contactNumbers must be an array.',
      });
    }

    const cleaned = contactNumbers
      .map((number) => String(number ?? '').trim())
      .filter((number) => number.length > 0);

    if (cleaned.length > MAX_CONTACT_NUMBERS) {
      return res.status(400).json({
        error: `Maximum of ${MAX_CONTACT_NUMBERS} contact numbers allowed.`,
      });
    }

    // Reject duplicate numbers.

    const deduped = Array.from(new Set(cleaned));

    if (deduped.length !== cleaned.length) {
      return res.status(400).json({
        error: 'Duplicate numbers are not allowed.',
      });
    }

    // Validate every number.

    for (const number of deduped) {
      if (!PHONE_RE.test(number)) {
        return res.status(400).json({
          error: `Invalid phone number: ${number}`,
        });
      }
    }

    // Keep the old singular field synchronized.

    await prisma.user.update({
      where: {
        id: req.user.id,
      },

      data: {
        contactNumbers: deduped,
        contactNumber: deduped[0] ?? null,
      },
    });

    return res.status(200).json({
      success: true,
      contactNumbers: deduped,
    });
  } catch (error) {
    console.error('[updateMyContactNumbers]', error);

    return res.status(500).json({
      error: 'Failed to save contact numbers.',
    });
  }
};
