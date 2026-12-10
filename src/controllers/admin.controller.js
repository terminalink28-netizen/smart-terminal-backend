// src/controllers/admin.controller.js

import { PrismaClient, Prisma } from '@prisma/client';
import bcrypt from 'bcrypt';
import pg from 'pg';
import { PrismaPg } from '@prisma/adapter-pg';
import { signVanQrToken } from '../utils/qr.util.js';

const pool = new pg.Pool({
  connectionString: process.env.DATABASE_URL,
});

const adapter = new PrismaPg(pool);
const prisma = new PrismaClient({ adapter });

const ACTIVE_TRIP_STATUSES = [
  'BOARDING',
  'DEPARTING',
  'DEPARTED',
  'ARRIVING',
  'QUEUED',
  'DELAYED',
];

const VALID_ROLES = ['ADMIN', 'DISPATCHER', 'DRIVER'];

const AUDIT_DEFAULT_LIMIT = 50;
const AUDIT_MAX_LIMIT = 5000;

// A user as it is safe to send to the browser.
// Never send password hashes or PIN hashes.
const SAFE_USER_SELECT = {
  id: true,
  name: true,
  email: true,
  driverId: true,
  contactNumber: true,
  role: true,
  isActive: true,
  approvalStatus: true,
  assignedVanId: true,
  assignedVan: {
    select: {
      id: true,
      plateNumber: true,
    },
  },
};

// ─── Helpers ─────────────────────────────────────────────────────────────────

class HttpError extends Error {
  constructor(statusCode, message) {
    super(message);
    this.statusCode = statusCode;
  }
}

function sendError(
  res,
  error,
  context,
  fallback,
  conflictMessage
) {
  if (error instanceof HttpError) {
    return res.status(error.statusCode).json({
      success: false,
      error: error.message,
    });
  }

  if (error instanceof Prisma.PrismaClientKnownRequestError) {
    if (error.code === 'P2025') {
      return res.status(404).json({
        success: false,
        error: 'That record no longer exists.',
      });
    }

    if (error.code === 'P2002') {
      return res.status(409).json({
        success: false,
        error: conflictMessage ?? 'That value is already in use.',
      });
    }

    if (error.code === 'P2003') {
      return res.status(409).json({
        success: false,
        error:
          conflictMessage ??
          'This record is still in use by other data.',
      });
    }
  }

  console.error(`[${context}]`, error);

  return res.status(500).json({
    success: false,
    error: fallback ?? 'An unexpected server error occurred.',
  });
}

/**
 * Writes one audit entry for the signed-in admin.
 *
 * Never throws. An audit failure must not undo or block
 * the action that was just completed.
 *
 * Exported so auth and trip controllers can use the same function.
 */
export async function writeAudit(
  req,
  { action, targetType, target, details }
) {
  try {
    const actorId = req.user?.id ?? null;

    let actorName = req.user?.name ?? null;

    if (!actorName && actorId) {
      const actor = await prisma.user.findUnique({
        where: {
          id: actorId,
        },
        select: {
          name: true,
        },
      });

      actorName = actor?.name ?? null;
    }

    await prisma.auditLog.create({
      data: {
        actorId,
        actorName: actorName ?? 'System',
        action,
        targetType: targetType ?? null,
        target: target ?? null,
        details: details ?? null,
      },
    });
  } catch (error) {
    console.error('[Audit Log Error]', error);
  }
}

// ─── Dashboard Stats ─────────────────────────────────────────────────────────

export const getSystemStats = async (req, res) => {
  try {
    const [
      totalUsers,
      totalVans,
      totalTrips,
      activeTrips,
      staff,
      fleet,
    ] = await Promise.all([
      prisma.user.count(),

      prisma.van.count(),

      prisma.trip.count(),

      prisma.trip.count({
        where: {
          status: {
            in: ACTIVE_TRIP_STATUSES,
          },
        },
      }),

      prisma.user.findMany({
        select: SAFE_USER_SELECT,
        orderBy: {
          name: 'asc',
        },
      }),

      prisma.van.findMany({
        orderBy: {
          plateNumber: 'asc',
        },
        include: {
          driver: {
            select: {
              id: true,
              name: true,
            },
          },
        },
      }),
    ]);

    // Every van's permanent scan token, so the admin table
    // can show a QR code for any van.
    const fleetWithQr = fleet.map((van) => ({
      ...van,
      qrToken: signVanQrToken(van.id),
    }));

    return res.status(200).json({
      stats: {
        totalUsers,
        totalVans,
        totalTrips,
        activeTrips,
      },
      staff,
      fleet: fleetWithQr,
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Admin Stats Error',
      'Failed to fetch system stats.'
    );
  }
};

// ─── Admin operational metrics ───────────────────────────────────────────────
// GET /admin/metrics?range=7d|30d
// Trip outcomes are grouped by their recorded terminal status-change date in
// Asia/Manila. Route/cooperative activity is grouped by Trip.scheduledTime.

function dateKeyInManila(value) {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Manila',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).formatToParts(value);

  const part = (type) => parts.find((item) => item.type === type)?.value;
  return `${part('year')}-${part('month')}-${part('day')}`;
}

function shiftDateKey(dateKey, days) {
  const [year, month, day] = dateKey.split('-').map(Number);
  return new Date(Date.UTC(year, month - 1, day + days))
    .toISOString()
    .slice(0, 10);
}

function manilaDayStartUtc(dateKey) {
  const [year, month, day] = dateKey.split('-').map(Number);
  // Philippine time is UTC+08:00 and does not observe daylight saving time.
  return new Date(Date.UTC(year, month - 1, day, -8, 0, 0, 0));
}

function emptyDailyMetrics(startDate, days) {
  return Array.from({ length: days }, (_, index) => {
    const date = shiftDateKey(startDate, index);
    return { date, completed: 0, cancelled: 0 };
  });
}

export const getAdminMetrics = async (req, res) => {
  try {
    const range = String(req.query.range ?? '7d').toLowerCase();
    if (!['7d', '30d'].includes(range)) {
      throw new HttpError(400, 'range must be 7d or 30d.');
    }

    const days = range === '30d' ? 30 : 7;
    const todayKey = dateKeyInManila(new Date());
    const startDate = shiftDateKey(todayKey, 1 - days);
    const endDateExclusive = shiftDateKey(todayKey, 1);
    const startAt = manilaDayStartUtc(startDate);
    const endAt = manilaDayStartUtc(endDateExclusive);

    const [tripRows, terminalStatusRows, fleetGroups, driverApprovalGroups] = await Promise.all([
      prisma.trip.findMany({
        where: {
          scheduledTime: {
            gte: startAt,
            lt: endAt,
          },
        },
        select: {
          route: {
            select: {
              id: true,
              name: true,
              origin: true,
              destination: true,
            },
          },
          van: {
            select: {
              cooperative: {
                select: {
                  id: true,
                  name: true,
                  acronym: true,
                },
              },
            },
          },
          queueCooperative: {
            select: {
              id: true,
              name: true,
              acronym: true,
            },
          },
        },
        orderBy: {
          scheduledTime: 'asc',
        },
      }),

      prisma.tripStatusHistory.groupBy({
        by: ['tripId', 'status'],
        where: {
          timestamp: {
            gte: startAt,
            lt: endAt,
          },
          status: {
            in: ['COMPLETED', 'CANCELLED'],
          },
        },
        _max: {
          timestamp: true,
        },
      }),

      prisma.van.groupBy({
        by: ['status'],
        _count: {
          _all: true,
        },
      }),

      prisma.user.groupBy({
        by: ['approvalStatus'],
        where: {
          role: 'DRIVER',
        },
        _count: {
          _all: true,
        },
      }),
    ]);

    // Keep only the latest terminal outcome per trip within the selected range,
    // so repeated status-history rows cannot inflate the trip outcome chart.
    const latestOutcomeByTrip = new Map();
    for (const row of terminalStatusRows) {
      const timestamp = row._max?.timestamp;
      if (!timestamp) continue;

      const event = {
        tripId: row.tripId,
        status: row.status,
        timestamp,
      };
      const existing = latestOutcomeByTrip.get(event.tripId);
      if (!existing || event.timestamp > existing.timestamp) {
        latestOutcomeByTrip.set(event.tripId, event);
      }
    }

    const tripsPerDay = emptyDailyMetrics(startDate, days);
    const dailyByDate = new Map(tripsPerDay.map((item) => [item.date, item]));

    for (const event of latestOutcomeByTrip.values()) {
      const day = dailyByDate.get(dateKeyInManila(event.timestamp));
      if (!day) continue;
      if (event.status === 'COMPLETED') day.completed += 1;
      if (event.status === 'CANCELLED') day.cancelled += 1;
    }

    const cooperativeCounts = new Map();
    const routeCounts = new Map();

    for (const trip of tripRows) {
      const cooperative = trip.van?.cooperative ?? trip.queueCooperative;
      const cooperativeId = cooperative?.id ?? 'unassigned';
      const cooperativeName = cooperative?.name ?? 'Unassigned';
      const cooperativeAcronym = cooperative?.acronym ?? '';

      if (!cooperativeCounts.has(cooperativeId)) {
        cooperativeCounts.set(cooperativeId, {
          id: cooperativeId,
          name: cooperativeName,
          label: cooperativeAcronym || cooperativeName,
          count: 0,
        });
      }
      cooperativeCounts.get(cooperativeId).count += 1;

      const routeId = trip.route?.id ?? 'unknown-route';
      const routeName = trip.route?.name || `${trip.route?.origin ?? 'Unknown'} → ${trip.route?.destination ?? 'Unknown'}`;
      if (!routeCounts.has(routeId)) {
        routeCounts.set(routeId, {
          id: routeId,
          name: routeName,
          label: routeName,
          count: 0,
        });
      }
      routeCounts.get(routeId).count += 1;
    }

    const byCooperative = [...cooperativeCounts.values()]
      .sort((a, b) => b.count - a.count || a.name.localeCompare(b.name))
      .slice(0, 6);

    const topRoutes = [...routeCounts.values()]
      .sort((a, b) => b.count - a.count || a.name.localeCompare(b.name))
      .slice(0, 6);

    const fleetStatus = fleetGroups.map((group) => ({
      status: group.status,
      count: group._count._all,
    }));

    const driverApprovals = driverApprovalGroups.map((group) => ({
      status: group.approvalStatus,
      count: group._count._all,
    }));

    const completedTrips = [...latestOutcomeByTrip.values()]
      .filter((event) => event.status === 'COMPLETED').length;
    const cancelledTrips = [...latestOutcomeByTrip.values()]
      .filter((event) => event.status === 'CANCELLED').length;

    return res.status(200).json({
      range,
      period: {
        startDate,
        endDate: todayKey,
        timeZone: 'Asia/Manila',
      },
      summary: {
        scheduledTrips: tripRows.length,
        completedTrips,
        cancelledTrips,
      },
      tripsPerDay,
      byCooperative,
      topRoutes,
      fleetStatus,
      driverApprovals,
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Admin Metrics Error',
      'Failed to load operational metrics.'
    );
  }
};


// ─── Staff Management ────────────────────────────────────────────────────────

export const createUser = async (req, res) => {
  try {
    const {
      name,
      email,
      role,
      driverId,
      password,
      vanId,
    } = req.body;

    if (!name?.trim() || !role || !password) {
      throw new HttpError(
        400,
        'name, role and password are required.'
      );
    }

    if (!VALID_ROLES.includes(role)) {
      throw new HttpError(400, 'Invalid role.');
    }

    if (role !== 'DRIVER' && !email?.trim()) {
      throw new HttpError(
        400,
        'Email address is required.'
      );
    }

    const hashedPassword = await bcrypt.hash(password, 10);

    const newUser = await prisma.$transaction(async (tx) => {
      // assignedVanId is unique. Check first to provide
      // a clear error instead of a raw unique constraint error.
      if (role === 'DRIVER' && vanId) {
        const holder = await tx.user.findUnique({
          where: {
            assignedVanId: vanId,
          },
        });

        if (holder) {
          throw new HttpError(
            400,
            `Van is already assigned to driver "${holder.name}".`
          );
        }
      }

      return tx.user.create({
        data: {
          name: name.trim(),
          role,

          email:
            role !== 'DRIVER'
              ? email.trim()
              : null,

          driverId:
            role === 'DRIVER'
              ? driverId
              : null,

          assignedVanId:
            role === 'DRIVER'
              ? vanId ?? null
              : null,

          passwordHash:
            role !== 'DRIVER'
              ? hashedPassword
              : null,

          pinHash:
            role === 'DRIVER'
              ? hashedPassword
              : null,

          isActive: true,
        },
        select: SAFE_USER_SELECT,
      });
    });

    await writeAudit(req, {
      action: 'USER_CREATED',
      targetType: 'User',
      target: newUser.name,
      details:
        `Created a ${newUser.role.toLowerCase()} account` +
        `${newUser.email ? ` (${newUser.email})` : ''}.`,
    });

    return res.status(201).json(newUser);
  } catch (error) {
    return sendError(
      res,
      error,
      'Create User Error',
      'Failed to create user.',
      'Email, Driver ID, or assigned van is already taken.'
    );
  }
};

export const updateUser = async (req, res) => {
  try {
    const {
      id,
    } = req.params;

    const {
      name,
      email,
      driverId,
      isActive,
      vanId,
    } = req.body;

    if (isActive === false && id === req.user?.id) {
      throw new HttpError(
        400,
        "You can't disable your own account."
      );
    }

    if (vanId !== undefined && vanId !== null) {
      const holder = await prisma.user.findUnique({
        where: {
          assignedVanId: vanId,
        },
      });

      if (holder && holder.id !== id) {
        throw new HttpError(
          400,
          `Van is already assigned to driver "${holder.name}".`
        );
      }
    }

    const updatedUser = await prisma.user.update({
      where: {
        id,
      },
      data: {
        ...(name && {
          name,
        }),

        ...(email && {
          email,
        }),

        ...(driverId && {
          driverId,
        }),

        ...(isActive !== undefined && {
          isActive,
        }),

        // vanId: null unassigns the van.
        ...(vanId !== undefined && {
          assignedVanId: vanId,
        }),
      },
      select: SAFE_USER_SELECT,
    });

    const toggled = typeof isActive === 'boolean';

    await writeAudit(req, {
      action: toggled
        ? isActive
          ? 'USER_ENABLED'
          : 'USER_DISABLED'
        : 'USER_UPDATED',

      targetType: 'User',
      target: updatedUser.name,

      details: toggled
        ? `${isActive ? 'Enabled' : 'Disabled'} the ${updatedUser.role.toLowerCase()} account.`
        : 'Updated account details.',
    });

    return res.status(200).json(updatedUser);
  } catch (error) {
    return sendError(
      res,
      error,
      'Update User Error',
      'Failed to update user.',
      'Email or Driver ID is already taken.'
    );
  }
};

export const deleteUser = async (req, res) => {
  try {
    const {
      id,
    } = req.params;

    const target = await prisma.user.findUnique({
      where: {
        id,
      },
      select: {
        id: true,
        name: true,
        role: true,
      },
    });

    if (!target) {
      throw new HttpError(
        404,
        'That user no longer exists.'
      );
    }

    if (id === req.user?.id) {
      throw new HttpError(
        400,
        "You can't delete your own account."
      );
    }

    if (target.role === 'ADMIN') {
      const admins = await prisma.user.count({
        where: {
          role: 'ADMIN',
        },
      });

      if (admins <= 1) {
        throw new HttpError(
          400,
          'This is the last admin account. Create another admin first.'
        );
      }
    }

    await prisma.user.delete({
      where: {
        id,
      },
    });

    await writeAudit(req, {
      action: 'USER_DELETED',
      targetType: 'User',
      target: target.name,
      details: `Deleted a ${target.role.toLowerCase()} account.`,
    });

    return res.status(200).json({
      message: 'User deleted successfully.',
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Delete User Error',
      'Failed to delete this user.',
      'Cannot delete this user. They are tied to existing trips. Disable the account instead.'
    );
  }
};

// ─── Fleet & Driver Combined Management ──────────────────────────────────────

export const createVan = async (req, res) => {
  try {
    const {
      plateNumber,
      capacity,
      status,
      driverName,
      driverPin,
    } = req.body;

    if (driverName && driverPin) {
      const hashedPassword = await bcrypt.hash(driverPin, 10);

      const {
        van,
        driver,
      } = await prisma.$transaction(async (tx) => {
        const newVan = await tx.van.create({
          data: {
            plateNumber,
            capacity,
            status,
          },
        });

        const newDriver = await tx.user.create({
          data: {
            name: driverName,
            role: 'DRIVER',
            driverId: plateNumber,
            assignedVanId: newVan.id,
            pinHash: hashedPassword,
            passwordHash: hashedPassword,
            isActive: true,
          },
        });

        return {
          van: newVan,
          driver: newDriver,
        };
      });

      await writeAudit(req, {
        action: 'VAN_CREATED',
        targetType: 'Van',
        target: van.plateNumber,
        details: `Registered with driver ${driver.name}.`,
      });

      return res.status(201).json({
        ...van,
        qrToken: signVanQrToken(van.id),

        driver: {
          id: driver.id,
          name: driver.name,
          driverId: driver.driverId,
          role: driver.role,
          isActive: driver.isActive,
        },
      });
    }

    const newVan = await prisma.van.create({
      data: {
        plateNumber,
        capacity,
        status,
      },
    });

    await writeAudit(req, {
      action: 'VAN_CREATED',
      targetType: 'Van',
      target: newVan.plateNumber,
      details: 'Registered a van.',
    });

    return res.status(201).json({
      ...newVan,
      qrToken: signVanQrToken(newVan.id),
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Create Van Error',
      'Failed to register the van.',
      'That plate number is already registered.'
    );
  }
};

export const updateVan = async (req, res) => {
  try {
    const {
      id,
    } = req.params;

    const {
      plateNumber,
      capacity,
      status,
    } = req.body;

    const updatedVan = await prisma.van.update({
      where: {
        id,
      },
      data: {
        plateNumber,
        capacity,
        status,
      },
    });

    await writeAudit(req, {
      action: 'VAN_UPDATED',
      targetType: 'Van',
      target: updatedVan.plateNumber,
      details:
        `Status ${updatedVan.status}, capacity ${updatedVan.capacity}.`,
    });

    return res.status(200).json(updatedVan);
  } catch (error) {
    return sendError(
      res,
      error,
      'Update Van Error',
      'Failed to update van.',
      'That plate number is already registered.'
    );
  }
};

export const deleteVan = async (req, res) => {
  try {
    const {
      id,
    } = req.params;

    const van = await prisma.van.findUnique({
      where: {
        id,
      },
      select: {
        id: true,
        plateNumber: true,
      },
    });

    if (!van) {
      throw new HttpError(
        404,
        'That van no longer exists.'
      );
    }

    await prisma.van.delete({
      where: {
        id,
      },
    });

    await writeAudit(req, {
      action: 'VAN_DELETED',
      targetType: 'Van',
      target: van.plateNumber,
      details: 'Removed the van.',
    });

    return res.status(200).json({
      message: 'Van deleted successfully.',
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Delete Van Error',
      'Failed to delete this van.',
      'Cannot delete this van. It is assigned to a driver or tied to existing trips.'
    );
  }
};

// ─── Audit Trail ─────────────────────────────────────────────────────────────
//
// GET /admin/audit-logs
//   ?search=   matches actor, action, target type, target or details
//   &action=   exact action, e.g. USER_CREATED
//   &from=&to= ISO timestamps
//   &cursor=   id of the last row of the previous page
//   &limit=    default 50, max 5000
//
// Returns { logs, nextCursor, total, actions }.
// total and actions are only computed on the first page.

export const getAuditLogs = async (req, res) => {
  try {
    const {
      search,
      action,
      from,
      to,
      cursor,
    } = req.query;

    const limit = Math.min(
      Math.max(
        parseInt(req.query.limit, 10) || AUDIT_DEFAULT_LIMIT,
        1
      ),
      AUDIT_MAX_LIMIT
    );

    const where = {};

    if (action) {
      where.action = String(action);
    }

    const range = {};

    const fromDate = from
      ? new Date(String(from))
      : null;

    const toDate = to
      ? new Date(String(to))
      : null;

    if (fromDate && !Number.isNaN(fromDate.getTime())) {
      range.gte = fromDate;
    }

    if (toDate && !Number.isNaN(toDate.getTime())) {
      range.lte = toDate;
    }

    if (Object.keys(range).length > 0) {
      where.timestamp = range;
    }

    const q = typeof search === 'string'
      ? search.trim()
      : '';

    if (q) {
      where.OR = [
        'actorName',
        'action',
        'targetType',
        'target',
        'details',
      ].map((field) => ({
        [field]: {
          contains: q,
          mode: 'insensitive',
        },
      }));
    }

    const isFirstPage = !cursor;

    const [
      rows,
      total,
      actionRows,
    ] = await Promise.all([
      prisma.auditLog.findMany({
        where,
        orderBy: [
          {
            timestamp: 'desc',
          },
          {
            id: 'desc',
          },
        ],
        take: limit + 1,

        ...(cursor
          ? {
              cursor: {
                id: String(cursor),
              },
              skip: 1,
            }
          : {}),
      }),

      isFirstPage
        ? prisma.auditLog.count({
            where,
          })
        : Promise.resolve(null),

      isFirstPage
        ? prisma.auditLog.findMany({
            distinct: ['action'],
            select: {
              action: true,
            },
            orderBy: {
              action: 'asc',
            },
          })
        : Promise.resolve(null),
    ]);

    const hasMore = rows.length > limit;

    const logs = hasMore
      ? rows.slice(0, limit)
      : rows;

    return res.status(200).json({
      logs,

      nextCursor: hasMore
        ? logs[logs.length - 1].id
        : null,

      ...(total !== null
        ? {
            total,
          }
        : {}),

      ...(actionRows
        ? {
            actions: actionRows.map((row) => row.action),
          }
        : {}),
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Get Audit Logs Error',
      'Failed to load audit logs.'
    );
  }
};

// ─── Driver Applications ─────────────────────────────────────────────────────

export const getPendingDrivers = async (req, res) => {
  try {
    const pending = await prisma.user.findMany({
      where: {
        role: 'DRIVER',
        approvalStatus: 'PENDING',
      },

      select: {
        id: true,
        name: true,
        driverId: true,
        contactNumber: true,
        licensePhotoUrl: true,
        createdAt: true,
        requestedMunicipalityId: true,
        requestedCooperativeId: true,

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
            isActive: true,
          },
        },

        assignedVan: {
          select: {
            id: true,
            plateNumber: true,
            capacity: true,
            cooperativeId: true,
          },
        },
      },

      orderBy: {
        createdAt: 'asc',
      },
    });

    return res.status(200).json(pending);
  } catch (error) {
    return sendError(
      res,
      error,
      'Get Pending Drivers Error',
      'Failed to load pending driver applications.'
    );
  }
};

export const approveDriver = async (req, res) => {
  try {
    const {
      cooperativeId,
    } = req.body;

    if (
      typeof cooperativeId !== 'string' ||
      !cooperativeId.trim()
    ) {
      throw new HttpError(
        400,
        'Select the cooperative that will be assigned to this driver.'
      );
    }

    const result = await prisma.$transaction(async (tx) => {
      const driver = await tx.user.findUnique({
        where: {
          id: req.params.id,
        },

        select: {
          id: true,
          name: true,
          driverId: true,
          role: true,
          approvalStatus: true,
          requestedMunicipalityId: true,
          assignedVanId: true,
        },
      });

      if (!driver || driver.role !== 'DRIVER') {
        throw new HttpError(
          404,
          'Driver not found.'
        );
      }

      if (driver.approvalStatus !== 'PENDING') {
        throw new HttpError(
          400,
          'This driver application has already been processed.'
        );
      }

      if (!driver.assignedVanId) {
        throw new HttpError(
          400,
          'This driver has no registered van assigned.'
        );
      }

      if (!driver.requestedMunicipalityId) {
        throw new HttpError(
          400,
          'The driver has no requested municipality. Review the application first.'
        );
      }

      const cooperative = await tx.cooperative.findFirst({
        where: {
          id: cooperativeId.trim(),
          isActive: true,

          municipalities: {
            some: {
              municipalityId: driver.requestedMunicipalityId,
            },
          },
        },

        select: {
          id: true,
          name: true,
        },
      });

      if (!cooperative) {
        throw new HttpError(
          400,
          'The selected cooperative is inactive or does not serve the driver’s requested municipality.'
        );
      }

      const van = await tx.van.findUnique({
        where: {
          id: driver.assignedVanId,
        },

        select: {
          id: true,
          plateNumber: true,
        },
      });

      if (!van) {
        throw new HttpError(
          400,
          'The driver’s registered van could not be found.'
        );
      }

      // Assign the approved cooperative to the van.
      await tx.van.update({
        where: {
          id: van.id,
        },

        data: {
          cooperativeId: cooperative.id,
        },
      });

      // Approve the driver only after the van assignment succeeds.
      const updatedDriver = await tx.user.update({
        where: {
          id: driver.id,
        },

        data: {
          approvalStatus: 'APPROVED',
          rejectionReason: null,
          isActive: true,
        },

        select: {
          id: true,
          name: true,
          driverId: true,
          approvalStatus: true,
          assignedVanId: true,
        },
      });

      return {
        driver: updatedDriver,
        van,
        cooperative,
      };
    });

    await writeAudit(req, {
      action: 'DRIVER_APPROVED',
      targetType: 'Driver',
      target: result.driver.name,

      details:
        `Approved driver application and assigned van ${result.van.plateNumber} ` +
        `to cooperative ${result.cooperative.name}.`,
    });

    return res.status(200).json({
      success: true,

      message:
        `${result.driver.name} approved and assigned to ${result.cooperative.name}.`,

      driver: result.driver,
      van: result.van,
      cooperative: result.cooperative,
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Approve Driver Error',
      'Failed to approve driver.'
    );
  }
};

export const rejectDriver = async (req, res) => {
  try {
    const reason =
      typeof req.body?.reason === 'string'
        ? req.body.reason.trim()
        : '';

    const result = await prisma.$transaction(async (tx) => {
      const driver = await tx.user.findUnique({
        where: {
          id: req.params.id,
        },

        select: {
          id: true,
          name: true,
          driverId: true,
          assignedVanId: true,
        },
      });

      if (!driver) {
        throw new HttpError(
          404,
          'Driver not found.'
        );
      }

      // Detach the van first: User.assignedVanId points to it.
      const updated = await tx.user.update({
        where: {
          id: driver.id,
        },

        data: {
          approvalStatus: 'REJECTED',
          isActive: false,
          rejectionReason: reason || null,
          assignedVanId: null,
        },

        select: {
          id: true,
          name: true,
          driverId: true,
          approvalStatus: true,
        },
      });

      // The van was created only for this application.
      // With no driver attached, remove it.
      if (driver.assignedVanId) {
        await tx.van.delete({
          where: {
            id: driver.assignedVanId,
          },
        });
      }

      return updated;
    });

    await writeAudit(req, {
      action: 'DRIVER_REJECTED',
      targetType: 'Driver',
      target: result.name,

      details: reason
        ? `Rejected application. Reason: ${reason}`
        : 'Rejected application.',
    });

    return res.status(200).json({
      message: `${result.name} rejected.`,
      driver: result,
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Reject Driver Error',
      'Failed to reject driver.'
    );
  }
};

// ─── Cooperative Management ──────────────────────────────────────────────────

// Shared municipality relation include for cooperative queries.
const cooperativeInclude = {
  municipalities: {
    include: {
      municipality: {
        select: {
          id: true,
          name: true,
        },
      },
    },
  },
};

// Format cooperative data consistently for the frontend.
function formatCooperative(cooperative) {
  return {
    id: cooperative.id,
    name: cooperative.name,
    acronym: cooperative.acronym ?? '',
    registeredBase: cooperative.registeredBase ?? '',
    isActive: cooperative.isActive,
    createdAt: cooperative.createdAt,

    municipalities: (cooperative.municipalities ?? []).map((item) => ({
      id: item.municipality.id,
      name: item.municipality.name,
    })),
  };
}

// GET /api/admin/municipalities
//
// Returns the municipalities for the cooperative management picker.
export const getMunicipalities = async (req, res) => {
  try {
    const municipalities = await prisma.municipality.findMany({
      orderBy: {
        name: 'asc',
      },

      select: {
        id: true,
        name: true,
        province: true,
      },
    });

    return res.status(200).json({
      success: true,
      municipalities,
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Get Municipalities Error',
      'Failed to load municipalities.'
    );
  }
};

// GET /api/admin/cooperatives
//
// Returns all cooperatives with their acronym, registered base,
// active status, and served municipalities.
export const getCooperatives = async (req, res) => {
  try {
    const rows = await prisma.cooperative.findMany({
      orderBy: {
        name: 'asc',
      },

      include: cooperativeInclude,
    });

    return res.status(200).json({
      success: true,
      cooperatives: rows.map(formatCooperative),
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Get Cooperatives Error',
      'Failed to load cooperatives.'
    );
  }
};

// POST /api/admin/cooperatives
//
// Creates a cooperative and its municipality coverage.
export const createCooperative = async (req, res) => {
  try {
    const name =
      typeof req.body?.name === 'string'
        ? req.body.name.trim()
        : '';

    const acronym =
      typeof req.body?.acronym === 'string'
        ? req.body.acronym.trim()
        : '';

    const registeredBase =
      typeof req.body?.registeredBase === 'string'
        ? req.body.registeredBase.trim()
        : '';

    const municipalityIds = req.body?.municipalityIds;

    // Validate cooperative name.
    if (name.length < 2 || name.length > 100) {
      throw new HttpError(
        400,
        'Cooperative name must be between 2 and 100 characters.'
      );
    }

    // Validate optional acronym.
    if (acronym.length > 40) {
      throw new HttpError(
        400,
        'Acronym must not exceed 40 characters.'
      );
    }

    // Validate optional registered base.
    if (registeredBase.length > 200) {
      throw new HttpError(
        400,
        'Registered base must not exceed 200 characters.'
      );
    }

    // Every cooperative must serve at least one municipality.
    if (!Array.isArray(municipalityIds) || municipalityIds.length === 0) {
      throw new HttpError(
        400,
        'Select at least one municipality.'
      );
    }

    const uniqueMunicipalityIds = [
      ...new Set(
        municipalityIds.map((id) =>
          typeof id === 'string' ? id.trim() : id
        )
      ),
    ];

    if (
      uniqueMunicipalityIds.some(
        (id) => typeof id !== 'string' || !id
      )
    ) {
      throw new HttpError(
        400,
        'Invalid municipality selection.'
      );
    }

    // Confirm that all selected municipalities exist.
    const existingMunicipalities = await prisma.municipality.findMany({
      where: {
        id: {
          in: uniqueMunicipalityIds,
        },
      },

      select: {
        id: true,
      },
    });

    if (existingMunicipalities.length !== uniqueMunicipalityIds.length) {
      throw new HttpError(
        400,
        'One or more selected municipalities do not exist.'
      );
    }

    const cooperative = await prisma.cooperative.create({
      data: {
        name,
        acronym: acronym || null,
        registeredBase: registeredBase || null,
        isActive: true,

        municipalities: {
          create: uniqueMunicipalityIds.map((municipalityId) => ({
            municipality: {
              connect: {
                id: municipalityId,
              },
            },
          })),
        },
      },

      include: cooperativeInclude,
    });

    await writeAudit(req, {
      action: 'COOPERATIVE_CREATED',
      targetType: 'Cooperative',
      target: cooperative.name,

      details:
        `Created cooperative${acronym ? ` (${acronym})` : ''} ` +
        `serving ${uniqueMunicipalityIds.length} municipality/municipalities.`,
    });

    return res.status(201).json({
      success: true,
      message: 'Cooperative created successfully.',
      cooperative: formatCooperative(cooperative),
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Create Cooperative Error',
      'Failed to create cooperative.',
      'The cooperative name or acronym is already in use.'
    );
  }
};

// PATCH /api/admin/cooperatives/:id
//
// Supports editing:
// - Cooperative name
// - Acronym
// - Registered base
// - Municipality coverage
// - Active/inactive status
export const updateCooperative = async (req, res) => {
  try {
    const {
      id,
    } = req.params;

    const {
      name,
      acronym,
      registeredBase,
      municipalityIds,
      isActive,
    } = req.body ?? {};

    // Confirm the cooperative exists before updating it.
    const existingCooperative = await prisma.cooperative.findUnique({
      where: {
        id,
      },

      select: {
        id: true,
        name: true,
      },
    });

    if (!existingCooperative) {
      throw new HttpError(
        404,
        'Cooperative not found.'
      );
    }

    const data = {};

    // Update cooperative name when supplied.
    if (name !== undefined) {
      if (
        typeof name !== 'string' ||
        name.trim().length < 2 ||
        name.trim().length > 100
      ) {
        throw new HttpError(
          400,
          'Cooperative name must be between 2 and 100 characters.'
        );
      }

      data.name = name.trim();
    }

    // Update acronym when supplied.
    // An empty string clears the optional acronym.
    if (acronym !== undefined) {
      if (
        typeof acronym !== 'string' ||
        acronym.trim().length > 40
      ) {
        throw new HttpError(
          400,
          'Acronym must be a text value of no more than 40 characters.'
        );
      }

      data.acronym = acronym.trim() || null;
    }

    // Update registered base when supplied.
    // An empty string clears the optional registered base.
    if (registeredBase !== undefined) {
      if (
        typeof registeredBase !== 'string' ||
        registeredBase.trim().length > 200
      ) {
        throw new HttpError(
          400,
          'Registered base must be a text value of no more than 200 characters.'
        );
      }

      data.registeredBase = registeredBase.trim() || null;
    }

    // Update active/inactive status when supplied.
    if (isActive !== undefined) {
      if (typeof isActive !== 'boolean') {
        throw new HttpError(
          400,
          'isActive must be true or false.'
        );
      }

      data.isActive = isActive;
    }

    let uniqueMunicipalityIds;

    // Validate municipality changes when supplied.
    if (municipalityIds !== undefined) {
      if (
        !Array.isArray(municipalityIds) ||
        municipalityIds.length === 0
      ) {
        throw new HttpError(
          400,
          'A cooperative must serve at least one municipality.'
        );
      }

      uniqueMunicipalityIds = [
        ...new Set(
          municipalityIds.map((municipalityId) =>
            typeof municipalityId === 'string'
              ? municipalityId.trim()
              : municipalityId
          )
        ),
      ];

      if (
        uniqueMunicipalityIds.some(
          (municipalityId) =>
            typeof municipalityId !== 'string' ||
            !municipalityId
        )
      ) {
        throw new HttpError(
          400,
          'Invalid municipality selection.'
        );
      }

      const existingMunicipalities = await prisma.municipality.findMany({
        where: {
          id: {
            in: uniqueMunicipalityIds,
          },
        },

        select: {
          id: true,
        },
      });

      if (
        existingMunicipalities.length !== uniqueMunicipalityIds.length
      ) {
        throw new HttpError(
          400,
          'One or more selected municipalities do not exist.'
        );
      }
    }

    // Make sure the request contains something to update.
    if (
      Object.keys(data).length === 0 &&
      uniqueMunicipalityIds === undefined
    ) {
      throw new HttpError(
        400,
        'No changes were provided.'
      );
    }

    // Save cooperative details and municipality coverage
    // together so partial updates cannot leave inconsistent data.
    const cooperative = await prisma.$transaction(async (tx) => {
      if (uniqueMunicipalityIds !== undefined) {
        // Remove existing municipality links.
        await tx.cooperativeMunicipality.deleteMany({
          where: {
            cooperativeId: id,
          },
        });

        // Insert the new municipality links.
        await tx.cooperativeMunicipality.createMany({
          data: uniqueMunicipalityIds.map((municipalityId) => ({
            cooperativeId: id,
            municipalityId,
          })),
        });
      }

      // Update cooperative fields.
      return tx.cooperative.update({
        where: {
          id,
        },

        data,

        include: cooperativeInclude,
      });
    });

    await writeAudit(req, {
      action: 'COOPERATIVE_UPDATED',
      targetType: 'Cooperative',
      target: cooperative.name,
      details:
        'Updated cooperative name, acronym, registered base, active status and/or municipality coverage.',
    });

    return res.status(200).json({
      success: true,
      message: 'Cooperative updated successfully.',
      cooperative: formatCooperative(cooperative),
    });
  } catch (error) {
    return sendError(
      res,
      error,
      'Update Cooperative Error',
      'Failed to update cooperative.',
      'The cooperative name or acronym is already in use.'
    );
  }
};