
import bcrypt from 'bcryptjs';
import { PrismaClient } from '@prisma/client';
import { Pool } from 'pg';
import { PrismaPg } from '@prisma/adapter-pg';

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
});

const adapter = new PrismaPg(pool);
const prisma = new PrismaClient({ adapter });

// GET /api/drivers/registration-options
// Public endpoint used to populate municipality and cooperative dropdowns.
export const getRegistrationOptions = async (req, res) => {
  try {
    const [municipalities, cooperatives] = await Promise.all([
      prisma.municipality.findMany({
        select: {
          id: true,
          name: true,
        },
        orderBy: {
          name: 'asc',
        },
      }),

      prisma.cooperative.findMany({
        where: {
          isActive: true,
        },
        select: {
          id: true,
          name: true,
          municipalities: {
            select: {
              municipalityId: true,
            },
          },
        },
        orderBy: {
          name: 'asc',
        },
      }),
    ]);

    return res.status(200).json({
      success: true,
      municipalities,
      cooperatives: cooperatives.map((cooperative) => ({
        id: cooperative.id,
        name: cooperative.name,
        municipalityIds: cooperative.municipalities.map(
          (item) => item.municipalityId
        ),
      })),
    });
  } catch (error) {
    console.error('[getRegistrationOptions]', error);

    return res.status(500).json({
      success: false,
      error: 'Failed to load registration options.',
    });
  }
};

// POST /api/drivers/register
// Driver requests a municipality and preferred cooperative.
// The van's approved cooperative remains NULL until admin approval.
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

    // Required-field validation
    if (
      !name ||
      !driverId ||
      !pin ||
      !contactNumber ||
      !plateNumber ||
      !capacity ||
      !requestedMunicipalityId ||
      !requestedCooperativeId
    ) {
      return res.status(400).json({
        success: false,
        error: 'Please complete all required fields.',
      });
    }

    // Normalize values
    const normalizedName = name.trim();
    const normalizedDriverId = driverId.trim().toUpperCase();
    const normalizedPlateNumber = plateNumber.trim().toUpperCase();
    const normalizedContactNumber = contactNumber.trim();
    const parsedCapacity = Number(capacity);

    // Name validation
    if (normalizedName.length < 2 || normalizedName.length > 100) {
      return res.status(400).json({
        success: false,
        error: 'Name must be between 2 and 100 characters.',
      });
    }

    // Driver ID validation
    if (!/^DRV-\d{3,}$/i.test(normalizedDriverId)) {
      return res.status(400).json({
        success: false,
        error: 'Driver ID must use the format DRV-001.',
      });
    }

    // PIN validation
    if (!/^\d{4,12}$/.test(String(pin))) {
      return res.status(400).json({
        success: false,
        error: 'PIN must contain 4 to 12 digits.',
      });
    }

    // Philippine mobile number validation
    if (!/^(\+?63|0)9\d{9}$/.test(normalizedContactNumber)) {
      return res.status(400).json({
        success: false,
        error: 'Please enter a valid Philippine mobile number.',
      });
    }

    // Plate number validation
    if (!/^[A-Z0-9\- ]{4,15}$/i.test(normalizedPlateNumber)) {
      return res.status(400).json({
        success: false,
        error: 'Please enter a valid plate number.',
      });
    }

    // Van capacity validation
    if (
      !Number.isInteger(parsedCapacity) ||
      parsedCapacity < 1 ||
      parsedCapacity > 30
    ) {
      return res.status(400).json({
        success: false,
        error: 'Van capacity must be between 1 and 30.',
      });
    }

    // License photo validation
    if (!req.file) {
      return res.status(400).json({
        success: false,
        error: 'Please upload your driver license photo.',
      });
    }

    // Verify municipality exists
    const municipality = await prisma.municipality.findUnique({
      where: {
        id: requestedMunicipalityId,
      },
      select: {
        id: true,
      },
    });

    if (!municipality) {
      return res.status(400).json({
        success: false,
        error: 'Selected municipality does not exist.',
      });
    }

    // Verify cooperative is active and serves selected municipality
    const cooperative = await prisma.cooperative.findFirst({
      where: {
        id: requestedCooperativeId,
        isActive: true,
        municipalities: {
          some: {
            municipalityId: requestedMunicipalityId,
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
        success: false,
        error: 'Selected cooperative is not available in that municipality.',
      });
    }

    // Check whether driver ID is already registered
    const existingDriver = await prisma.user.findFirst({
      where: {
        driverId: normalizedDriverId,
      },
      select: {
        id: true,
      },
    });

    if (existingDriver) {
      return res.status(409).json({
        success: false,
        error: 'This Driver ID is already registered.',
      });
    }

    // Check whether plate number is already registered
    const existingVan = await prisma.van.findFirst({
      where: {
        plateNumber: normalizedPlateNumber,
      },
      select: {
        id: true,
      },
    });

    if (existingVan) {
      return res.status(409).json({
        success: false,
        error: 'This plate number is already registered.',
      });
    }

    // Hash the driver's PIN
    const saltRounds = 10;
    const pinHash = await bcrypt.hash(String(pin), saltRounds);

    // Use a transaction so the van and driver are created together
    const result = await prisma.$transaction(async (tx) => {
      const van = await tx.van.create({
        data: {
          plateNumber: normalizedPlateNumber,
          capacity: parsedCapacity,
          status: 'IDLE',

          // Do not assign the approved cooperative here.
          // Admin must confirm the cooperative during approval.
          cooperativeId: null,
        },
      });

      const driver = await tx.user.create({
        data: {
          name: normalizedName,
          driverId: normalizedDriverId,
          pinHash,
          contactNumber: normalizedContactNumber,

          role: 'DRIVER',
          approvalStatus: 'PENDING',
          isActive: true,

          licensePhotoUrl: req.file.path,

          requestedMunicipalityId,
          requestedCooperativeId,

          assignedVanId: van.id,
        },
        select: {
          id: true,
          name: true,
          driverId: true,
          role: true,
          approvalStatus: true,
          contactNumber: true,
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
          assignedVan: {
            select: {
              id: true,
              plateNumber: true,
              capacity: true,
              status: true,
            },
          },
          createdAt: true,
        },
      });

      return driver;
    });

    return res.status(201).json({
      success: true,
      message: 'Driver registration submitted successfully. Please wait for admin approval.',
      driver: result,
    });
  } catch (error) {
    console.error('[registerDriver]', error);

    if (error.code === 'P2002') {
      return res.status(409).json({
        success: false,
        error: 'Driver ID or plate number is already registered.',
      });
    }

    if (error.code === 'P2003') {
      return res.status(400).json({
        success: false,
        error: 'Invalid municipality or cooperative selection.',
      });
    }

    return res.status(500).json({
      success: false,
      error: 'Driver registration failed. Please try again.',
    });
  }
};

// GET /api/drivers/me/contact-numbers
export const getMyContactNumbers = async (req, res) => {
  try {
    const userId = req.user.id;

    const driver = await prisma.user.findUnique({
      where: {
        id: userId,
      },
      select: {
        contactNumbers: true,
      },
    });

    if (!driver) {
      return res.status(404).json({
        success: false,
        error: 'Driver account not found.',
      });
    }

    return res.status(200).json({
      success: true,
      contactNumbers: driver.contactNumbers || [],
    });
  } catch (error) {
    console.error('[getMyContactNumbers]', error);

    return res.status(500).json({
      success: false,
      error: 'Failed to load contact numbers.',
    });
  }
};

// PATCH /api/drivers/me/contact-numbers
export const updateMyContactNumbers = async (req, res) => {
  try {
    const userId = req.user.id;
    const { contactNumbers } = req.body;

    if (!Array.isArray(contactNumbers)) {
      return res.status(400).json({
        success: false,
        error: 'Contact numbers must be provided as an array.',
      });
    }

    if (contactNumbers.length > 5) {
      return res.status(400).json({
        success: false,
        error: 'You can save a maximum of 5 contact numbers.',
      });
    }

    const normalizedNumbers = contactNumbers.map((number) =>
      String(number).trim()
    );

    const invalidNumber = normalizedNumbers.some(
      (number) => !/^(\+?63|0)9\d{9}$/.test(number)
    );

    if (invalidNumber) {
      return res.status(400).json({
        success: false,
        error: 'One or more contact numbers are invalid.',
      });
    }

    const uniqueNumbers = [...new Set(normalizedNumbers)];

    const updatedDriver = await prisma.user.update({
      where: {
        id: userId,
      },
      data: {
        contactNumbers: uniqueNumbers,
      },
      select: {
        contactNumbers: true,
      },
    });

    return res.status(200).json({
      success: true,
      message: 'Contact numbers updated successfully.',
      contactNumbers: updatedDriver.contactNumbers,
    });
  } catch (error) {
    console.error('[updateMyContactNumbers]', error);

    if (error.code === 'P2025') {
      return res.status(404).json({
        success: false,
        error: 'Driver account not found.',
      });
    }

    return res.status(500).json({
      success: false,
      error: 'Failed to update contact numbers.',
    });
  }
};
