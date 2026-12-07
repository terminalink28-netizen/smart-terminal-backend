
import jwt from 'jsonwebtoken';

function getTokenTiming(token) {
  const claims = jwt.decode(token);

  if (!claims || typeof claims !== 'object') {
    return { validPayload: false };
  }

  const issuedAt = Number.isFinite(claims.iat) ? claims.iat : null;
  const expiresAt = Number.isFinite(claims.exp) ? claims.exp : null;

  return {
    validPayload: true,
    issuedAt: issuedAt
      ? new Date(issuedAt * 1000).toISOString()
      : null,
    expiresAt: expiresAt
      ? new Date(expiresAt * 1000).toISOString()
      : null,
    lifetimeMinutes:
      issuedAt && expiresAt
        ? Math.round((expiresAt - issuedAt) / 60)
        : null,
    serverTime: new Date().toISOString(),
  };
}

export const requireAuth = (req, res, next) => {
  const authHeader = req.headers.authorization || '';
  const bearerMatch = authHeader.match(/^Bearer\s+(.+)$/i);

  const bearerToken = bearerMatch?.[1]?.trim() || null;
  const cookieToken = req.cookies?.token;
  const token = bearerToken || cookieToken;

  if (!token) {
    return res.status(401).json({
      error: 'Authentication required.',
    });
  }

  if (!process.env.JWT_SECRET) {
    console.error('[Auth] JWT_SECRET is missing.');
    return res.status(500).json({
      error: 'Authentication service is not configured.',
    });
  }

  try {
    const decoded = jwt.verify(token, process.env.JWT_SECRET);

    req.user = decoded;

    console.log('[Auth] Token verified:', {
      userId: decoded.id || decoded.userId || decoded.sub,
      expiresAt: decoded.exp
        ? new Date(decoded.exp * 1000).toISOString()
        : null,
    });

    return next();
  } catch (error) {
    if (error.name === 'TokenExpiredError') {
      console.error('[Auth] Token expired:', {
        ...getTokenTiming(token),
        expiredAt: error.expiredAt?.toISOString?.() || null,
      });

      return res.status(401).json({
        error: 'Your session has expired. Please log in again.',
        code: 'TOKEN_EXPIRED',
      });
    }

    console.error('[Auth] JWT verification failed:', error.name);

    return res.status(401).json({
      error: 'Invalid authentication token.',
      code: 'INVALID_TOKEN',
    });
  }
};

export const requireRoles = (allowedRoles) => {
  return (req, res, next) => {
    const userRole = req.user?.role?.toUpperCase();
    const authorizedRoles = allowedRoles.map((role) =>
      role.toUpperCase()
    );

    if (!userRole || !authorizedRoles.includes(userRole)) {
      return res.status(403).json({
        error: 'Access denied. Insufficient permissions.',
      });
    }

    return next();
  };
};
