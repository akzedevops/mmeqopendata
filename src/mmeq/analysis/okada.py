"""
Pure-NumPy vectorized Okada (1992) ``dc3d`` rectangular finite-fault solver.

Computes internal displacements and displacement gradients in a homogeneous,
isotropic elastic half-space (``z <= 0``) following Okada (1992, Table 6 /
NIED ``DC3D.f``), and resolves static Coulomb failure stress change (dCFS)
onto Aki & Richards (2002) receiver fault planes.

Coordinate conventions
----------------------
* Okada fault frame: ``+X`` along strike, ``+Z`` upward (half-space ``z <= 0``),
  ``+Y = Z x X`` (90 deg CCW from strike; left of fault looking down-strike).
  Fault dips to the right looking down-strike (Aki & Richards convention).
* Dislocations: ``disl1`` left-lateral strike-slip (``rake = 0 deg``),
  ``disl2`` reverse/up-dip slip (``rake = +90 deg``), ``disl3`` tensile opening.
* Stress: continuum-mechanics tension-positive convention; ``dCFS = tau + mu' * sigma_n``
  where positive ``sigma_n`` is unclamping.

References
----------
Okada, Y. (1992). Internal deformation due to shear and tensile faults in a
    half-space. Bull. Seism. Soc. Am., 82(2), 1018-1040.
Aki, K., & Richards, P. G. (2002). Quantitative Seismology (2nd ed.).
"""

from __future__ import annotations

import math

import numpy as np

_EPS = 1e-6
_PI2 = 2.0 * math.pi


def _dccon0(alpha: np.ndarray, dip_deg: np.ndarray):
    """Medium constants and fault-dip trigonometric constants (Okada DC3D DCCON0)."""
    alp1 = 0.5 * (1.0 - alpha)
    alp2 = 0.5 * alpha
    alp3 = (1.0 - alpha) / alpha
    alp4 = 1.0 - alpha
    alp5 = alpha

    dip_rad = np.deg2rad(dip_deg)
    sd = np.sin(dip_rad)
    cd = np.cos(dip_rad)
    near_vert = np.abs(cd) < _EPS
    cd = np.where(near_vert, 0.0, cd)
    sd = np.where(near_vert & (sd > 0.0), 1.0, sd)
    sd = np.where(near_vert & (sd < 0.0), -1.0, sd)

    sdsd = sd * sd
    cdcd = cd * cd
    sdcd = sd * cd
    s2d = 2.0 * sdcd
    c2d = cdcd - sdsd
    return alp1, alp2, alp3, alp4, alp5, sd, cd, sdsd, cdcd, sdcd, s2d, c2d


def _dccon2(
    xi: np.ndarray,
    et: np.ndarray,
    q: np.ndarray,
    sd: np.ndarray,
    cd: np.ndarray,
    kxi: np.ndarray,
    ket: np.ndarray,
):
    """Station geometry constants for finite rectangular source (Okada DC3D DCCON2)."""
    xi = np.where(np.abs(xi) < _EPS, 0.0, xi)
    et = np.where(np.abs(et) < _EPS, 0.0, et)
    q = np.where(np.abs(q) < _EPS, 0.0, q)

    xi2 = xi * xi
    et2 = et * et
    q2 = q * q
    r2 = xi2 + et2 + q2
    r = np.sqrt(r2)
    r_zero = r == 0.0
    r_safe = np.where(r_zero, 1.0, r)
    r2_safe = np.where(r_zero, 1.0, r2)
    r3_safe = r_safe * r2_safe
    r5_safe = r3_safe * r2_safe

    y = et * cd + q * sd
    d = et * sd - q * cd

    q_nz = q != 0.0
    q_safe = np.where(q_nz, q, 1.0)
    tt = np.where(q_nz, np.arctan(xi * et / (q_safe * r_safe)), 0.0)

    rxi = r + xi
    rmxi = r - xi
    rxi_safe = np.where(kxi | (rxi <= 0.0), 1.0, rxi)
    rmxi_safe = np.where((~kxi) | (rmxi <= 0.0), 1.0, rmxi)
    alx = np.where(kxi, -np.log(rmxi_safe), np.log(rxi_safe))
    x11 = np.where(kxi | r_zero | (rxi <= 0.0), 0.0, 1.0 / (r_safe * rxi_safe))
    x32 = np.where(kxi | r_zero | (rxi <= 0.0), 0.0, (r_safe + rxi_safe) * x11 * x11 / r_safe)

    ret = r + et
    rmet = r - et
    ret_safe = np.where(ket | (ret <= 0.0), 1.0, ret)
    rmet_safe = np.where((~ket) | (rmet <= 0.0), 1.0, rmet)
    ale = np.where(ket, -np.log(rmet_safe), np.log(ret_safe))
    y11 = np.where(ket | r_zero | (ret <= 0.0), 0.0, 1.0 / (r_safe * ret_safe))
    y32 = np.where(ket | r_zero | (ret <= 0.0), 0.0, (r_safe + ret_safe) * y11 * y11 / r_safe)

    ey = np.where(r_zero, 0.0, sd / r_safe - y * q / r3_safe)
    ez = np.where(r_zero, 0.0, cd / r_safe + d * q / r3_safe)
    fy = np.where(r_zero, 0.0, d / r3_safe + xi2 * y32 * sd)
    fz = np.where(r_zero, 0.0, y / r3_safe + xi2 * y32 * cd)
    gy = 2.0 * x11 * sd - y * q * x32
    gz = 2.0 * x11 * cd + d * q * x32
    hy = d * q * x32 + xi * q * y32 * sd
    hz = y * q * x32 + xi * q * y32 * cd

    return (
        xi, et, q, xi2, et2, q2, r, r_safe, r2_safe, r3_safe, r5_safe, r_zero,
        y, d, tt, alx, ale, x11, y11, x32, y32,
        ey, ez, fy, fz, gy, gz, hy, hz,
    )


def _ua(c0, c2, d1, d2, d3, use_d1: bool, use_d2: bool, use_d3: bool):
    """Part A of Okada (1992) internal displacement and derivatives (DC3D UA)."""
    alp1, alp2, _alp3, _alp4, _alp5, sd, cd, _sdsd, _cdcd, _sdcd, _s2d, _c2d = c0
    (
        xi, et, q, xi2, _et2, q2, _r, r_safe, _r2_safe, r3_safe, _r5_safe, r_zero,
        y, d, tt, alx, ale, x11, y11, _x32, y32,
        ey, ez, fy, fz, gy, gz, hy, hz,
    ) = c2

    u = [np.zeros_like(xi) for _ in range(12)]
    inv_r = np.where(r_zero, 0.0, 1.0 / r_safe)
    inv_r3 = np.where(r_zero, 0.0, 1.0 / r3_safe)
    xy = xi * y11
    qx = q * x11
    qy = q * y11

    if use_d1:
        f = d1 / _PI2
        u[0] += f * (0.5 * tt + alp2 * xi * qy)
        u[1] += f * (alp2 * q * inv_r)
        u[2] += f * (alp1 * ale - alp2 * q * qy)
        u[3] += f * (-alp1 * qy - alp2 * xi2 * q * y32)
        u[4] += f * (-alp2 * xi * q * inv_r3)
        u[5] += f * (alp1 * xy + alp2 * xi * q2 * y32)
        u[6] += f * (alp1 * xy * sd + alp2 * xi * fy + 0.5 * d * x11)
        u[7] += f * (alp2 * ey)
        u[8] += f * (alp1 * (cd * inv_r + qy * sd) - alp2 * q * fy)
        u[9] += f * (alp1 * xy * cd + alp2 * xi * fz + 0.5 * y * x11)
        u[10] += f * (alp2 * ez)
        u[11] += f * (-alp1 * (sd * inv_r - qy * cd) - alp2 * q * fz)

    if use_d2:
        f = d2 / _PI2
        u[0] += f * (alp2 * q * inv_r)
        u[1] += f * (0.5 * tt + alp2 * et * qx)
        u[2] += f * (alp1 * alx - alp2 * q * qx)
        u[3] += f * (-alp2 * xi * q * inv_r3)
        u[4] += f * (-0.5 * qy - alp2 * et * q * inv_r3)
        u[5] += f * (alp1 * inv_r + alp2 * q2 * inv_r3)
        u[6] += f * (alp2 * ey)
        u[7] += f * (alp1 * d * x11 + 0.5 * xy * sd + alp2 * et * gy)
        u[8] += f * (alp1 * y * x11 - alp2 * q * gy)
        u[9] += f * (alp2 * ez)
        u[10] += f * (alp1 * y * x11 + 0.5 * xy * cd + alp2 * et * gz)
        u[11] += f * (-alp1 * d * x11 - alp2 * q * gz)

    if use_d3:
        f = d3 / _PI2
        u[0] += f * (-alp1 * ale - alp2 * q * qy)
        u[1] += f * (-alp1 * alx - alp2 * q * qx)
        u[2] += f * (0.5 * tt - alp2 * (et * qx + xi * qy))
        u[3] += f * (-alp1 * xy + alp2 * xi * q2 * y32)
        u[4] += f * (-alp1 * inv_r + alp2 * q2 * inv_r3)
        u[5] += f * (-alp1 * qy - alp2 * q * q2 * y32)
        u[6] += f * (-alp1 * (cd * inv_r + qy * sd) - alp2 * q * fy)
        u[7] += f * (-alp1 * y * x11 - alp2 * q * gy)
        u[8] += f * (alp1 * (d * x11 + xy * sd) + alp2 * q * hy)
        u[9] += f * (alp1 * (sd * inv_r - qy * cd) - alp2 * q * fz)
        u[10] += f * (alp1 * d * x11 - alp2 * q * gz)
        u[11] += f * (alp1 * (y * x11 + xy * cd) + alp2 * q * hz)

    return u


def _ub(c0, c2, d1, d2, d3, use_d1: bool, use_d2: bool, use_d3: bool):
    """Part B of Okada (1992) internal displacement and derivatives (DC3D UB)."""
    _alp1, _alp2, alp3, _alp4, _alp5, sd, cd, sdsd, _cdcd, sdcd, _s2d, _c2d = c0
    (
        xi, et, q, xi2, _et2, q2, r, r_safe, _r2_safe, r3_safe, _r5_safe, r_zero,
        y, d, tt, _alx, ale, x11, y11, _x32, y32,
        ey, ez, fy, fz, gy, gz, hy, hz,
    ) = c2

    rd = r + d
    rd_bad = r_zero | (np.abs(rd) < 1e-12)
    rd_safe = np.where(rd_bad, 1.0, rd)
    rd2_safe = rd_safe * rd_safe
    log_rd = np.where(rd_bad | (rd <= 0.0), 0.0, np.log(np.where(rd > 0.0, rd, 1.0)))
    d11 = np.where(rd_bad, 0.0, 1.0 / (r_safe * rd_safe))

    aj2 = xi * y / rd_safe * d11
    aj5 = -(d + y * y / rd_safe) * d11

    cd_nz = cd != 0.0
    cd_safe = np.where(cd_nz, cd, 1.0)
    cdcd_safe = cd_safe * cd_safe

    # General (dip != 90 deg) branch
    x_rad = np.sqrt(xi2 + q2)
    denom = xi * (r + x_rad) * cd_safe
    xi_nz = xi != 0.0
    denom_nz = np.abs(denom) > 0.0
    denom_safe = np.where(xi_nz & denom_nz, denom, 1.0)
    numer = et * (x_rad + q * cd) + x_rad * (r + x_rad) * sd
    atan_val = np.where(xi_nz & denom_nz, np.arctan(numer / denom_safe), 0.0)
    ai4_gen = np.where(xi_nz, (xi / rd_safe * sdcd + 2.0 * atan_val) / cdcd_safe, 0.0)
    ai3_gen = (y * cd / rd_safe - ale + sd * log_rd) / cdcd_safe
    ak1_gen = xi * (d11 - y11 * sd) / cd_safe
    ak3_gen = (q * y11 - y * d11) / cd_safe
    aj3_gen = (ak1_gen - aj2 * sd) / cd_safe
    aj6_gen = (ak3_gen - aj5 * sd) / cd_safe

    # Vertical (dip == 90 deg, cd == 0) branch
    ai3_v = 0.5 * (et / rd_safe + y * q / rd2_safe - ale)
    ai4_v = 0.5 * xi * y / rd2_safe
    ak1_v = xi * q / rd_safe * d11
    ak3_v = sd / rd_safe * (xi2 * d11 - 1.0)
    aj3_v = -xi / rd2_safe * (q2 * d11 - 0.5)
    aj6_v = -y / rd2_safe * (xi2 * d11 - 0.5)

    ai3 = np.where(cd_nz, ai3_gen, ai3_v)
    ai4 = np.where(cd_nz, ai4_gen, ai4_v)
    ak1 = np.where(cd_nz, ak1_gen, ak1_v)
    ak3 = np.where(cd_nz, ak3_gen, ak3_v)
    aj3 = np.where(cd_nz, aj3_gen, aj3_v)
    aj6 = np.where(cd_nz, aj6_gen, aj6_v)

    inv_r = np.where(r_zero, 0.0, 1.0 / r_safe)
    inv_r3 = np.where(r_zero, 0.0, 1.0 / r3_safe)
    xy = xi * y11
    ai1 = -xi / rd_safe * cd - ai4 * sd
    ai2 = log_rd + ai3 * sd
    ak2 = inv_r + ak3 * sd
    ak4 = xy * cd - ak1 * sd
    aj1 = aj5 * cd - aj6 * sd
    aj4 = -xy - aj2 * cd + aj3 * sd

    qx = q * x11
    qy = q * y11
    u = [np.zeros_like(xi) for _ in range(12)]

    if use_d1:
        f = d1 / _PI2
        u[0] += f * (-xi * qy - tt - alp3 * ai1 * sd)
        u[1] += f * (-q * inv_r + alp3 * y / rd_safe * sd)
        u[2] += f * (q * qy - alp3 * ai2 * sd)
        u[3] += f * (xi2 * q * y32 - alp3 * aj1 * sd)
        u[4] += f * (xi * q * inv_r3 - alp3 * aj2 * sd)
        u[5] += f * (-xi * q2 * y32 - alp3 * aj3 * sd)
        u[6] += f * (-xi * fy - d * x11 + alp3 * (xy + aj4) * sd)
        u[7] += f * (-ey + alp3 * (inv_r + aj5) * sd)
        u[8] += f * (q * fy - alp3 * (qy - aj6) * sd)
        u[9] += f * (-xi * fz - y * x11 + alp3 * ak1 * sd)
        u[10] += f * (-ez + alp3 * y * d11 * sd)
        u[11] += f * (q * fz + alp3 * ak2 * sd)

    if use_d2:
        f = d2 / _PI2
        u[0] += f * (-q * inv_r + alp3 * ai3 * sdcd)
        u[1] += f * (-et * qx - tt - alp3 * xi / rd_safe * sdcd)
        u[2] += f * (q * qx + alp3 * ai4 * sdcd)
        u[3] += f * (xi * q * inv_r3 + alp3 * aj4 * sdcd)
        u[4] += f * (et * q * inv_r3 + qy + alp3 * aj5 * sdcd)
        u[5] += f * (-q2 * inv_r3 + alp3 * aj6 * sdcd)
        u[6] += f * (-ey + alp3 * aj1 * sdcd)
        u[7] += f * (-et * gy - xy * sd + alp3 * aj2 * sdcd)
        u[8] += f * (q * gy + alp3 * aj3 * sdcd)
        u[9] += f * (-ez - alp3 * ak3 * sdcd)
        u[10] += f * (-et * gz - xy * cd - alp3 * xi * d11 * sdcd)
        u[11] += f * (q * gz - alp3 * ak4 * sdcd)

    if use_d3:
        f = d3 / _PI2
        u[0] += f * (q * qy - alp3 * ai3 * sdsd)
        u[1] += f * (q * qx + alp3 * xi / rd_safe * sdsd)
        u[2] += f * (et * qx + xi * qy - tt - alp3 * ai4 * sdsd)
        u[3] += f * (-xi * q2 * y32 - alp3 * aj4 * sdsd)
        u[4] += f * (-q2 * inv_r3 - alp3 * aj5 * sdsd)
        u[5] += f * (q * q2 * y32 - alp3 * aj6 * sdsd)
        u[6] += f * (q * fy - alp3 * aj1 * sdsd)
        u[7] += f * (q * gy - alp3 * aj2 * sdsd)
        u[8] += f * (-q * hy - alp3 * aj3 * sdsd)
        u[9] += f * (q * fz + alp3 * ak3 * sdsd)
        u[10] += f * (q * gz + alp3 * xi * d11 * sdsd)
        u[11] += f * (-q * hz + alp3 * ak4 * sdsd)

    return u


def _uc(c0, c2, z, d1, d2, d3, use_d1: bool, use_d2: bool, use_d3: bool):
    """Part C of Okada (1992) internal displacement and derivatives (DC3D UC)."""
    _alp1, _alp2, _alp3, alp4, alp5, sd, cd, sdsd, cdcd, sdcd, _s2d, _c2d = c0
    (
        xi, et, q, xi2, et2, q2, r, r_safe, r2_safe, r3_safe, r5_safe, r_zero,
        y, d, _tt, _alx, _ale, x11, y11, x32, y32,
        _ey, _ez, _fy, _fz, _gy, _gz, _hy, _hz,
    ) = c2

    inv_r = np.where(r_zero, 0.0, 1.0 / r_safe)
    inv_r2 = np.where(r_zero, 0.0, 1.0 / r2_safe)
    inv_r3 = np.where(r_zero, 0.0, 1.0 / r3_safe)
    inv_r5 = np.where(r_zero, 0.0, 1.0 / r5_safe)

    c = d + z
    x53 = (8.0 * r2_safe + 9.0 * r * xi + 3.0 * xi2) * x11 * x11 * x11 * inv_r2
    y53 = (8.0 * r2_safe + 9.0 * r * et + 3.0 * et2) * y11 * y11 * y11 * inv_r2
    h = q * cd - z
    z32 = sd * inv_r3 - h * y32
    z53 = 3.0 * sd * inv_r5 - h * y53
    y0 = y11 - xi2 * y32
    z0 = z32 - xi2 * z53
    ppy = cd * inv_r3 + q * y32 * sd
    ppz = sd * inv_r3 - q * y32 * cd
    qq = z * y32 + z32 + z0
    qqy = 3.0 * c * d * inv_r5 - qq * sd
    qqz = 3.0 * c * y * inv_r5 - qq * cd + q * y32
    xy = xi * y11
    qy = q * y11
    qr = 3.0 * q * inv_r5
    cdr = (c + d) * inv_r3
    yy0 = y * inv_r3 - y0 * cd

    u = [np.zeros_like(xi) for _ in range(12)]

    if use_d1:
        f = d1 / _PI2
        u[0] += f * (alp4 * xy * cd - alp5 * xi * q * z32)
        u[1] += f * (alp4 * (cd * inv_r + 2.0 * qy * sd) - alp5 * c * q * inv_r3)
        u[2] += f * (alp4 * qy * cd - alp5 * (c * et * inv_r3 - z * y11 + xi2 * z32))
        u[3] += f * (alp4 * y0 * cd - alp5 * q * z0)
        u[4] += f * (-alp4 * xi * (cd * inv_r3 + 2.0 * q * y32 * sd) + alp5 * c * xi * qr)
        u[5] += f * (-alp4 * xi * q * y32 * cd + alp5 * xi * (3.0 * c * et * inv_r5 - qq))
        u[6] += f * (-alp4 * xi * ppy * cd - alp5 * xi * qqy)
        u[7] += f * (
            alp4 * 2.0 * (d * inv_r3 - y0 * sd) * sd
            - y * inv_r3 * cd
            - alp5 * (cdr * sd - et * inv_r3 - c * y * qr)
        )
        u[8] += f * (
            -alp4 * q * inv_r3
            + yy0 * sd
            + alp5 * (cdr * cd + c * d * qr - (y0 * cd + q * z0) * sd)
        )
        u[9] += f * (alp4 * xi * ppz * cd - alp5 * xi * qqz)
        u[10] += f * (alp4 * 2.0 * (y * inv_r3 - y0 * cd) * sd + d * inv_r3 * cd - alp5 * (cdr * cd + c * d * qr))
        u[11] += f * (yy0 * cd - alp5 * (cdr * sd - c * y * qr - y0 * sdsd + q * z0 * cd))

    if use_d2:
        f = d2 / _PI2
        u[0] += f * (alp4 * cd * inv_r - qy * sd - alp5 * c * q * inv_r3)
        u[1] += f * (alp4 * y * x11 - alp5 * c * et * q * x32)
        u[2] += f * (-d * x11 - xy * sd - alp5 * c * (x11 - q2 * x32))
        u[3] += f * (-alp4 * xi * inv_r3 * cd + alp5 * c * xi * qr + xi * q * y32 * sd)
        u[4] += f * (-alp4 * y * inv_r3 + alp5 * c * et * qr)
        u[5] += f * (d * inv_r3 - y0 * sd + alp5 * c * inv_r3 * (1.0 - 3.0 * q2 * inv_r2))
        u[6] += f * (-alp4 * et * inv_r3 + y0 * sdsd - alp5 * (cdr * sd - c * y * qr))
        u[7] += f * (alp4 * (x11 - y * y * x32) - alp5 * c * ((d + 2.0 * q * cd) * x32 - y * et * q * x53))
        u[8] += f * (xi * ppy * sd + y * d * x32 + alp5 * c * ((y + 2.0 * q * sd) * x32 - y * q2 * x53))
        u[9] += f * (-q * inv_r3 + y0 * sdcd - alp5 * (cdr * cd + c * d * qr))
        u[10] += f * (alp4 * y * d * x32 - alp5 * c * ((y - 2.0 * q * sd) * x32 + d * et * q * x53))
        u[11] += f * (-xi * ppz * sd + x11 - d * d * x32 - alp5 * c * ((d - 2.0 * q * cd) * x32 - d * q2 * x53))

    if use_d3:
        f = d3 / _PI2
        u[0] += f * (-alp4 * (sd * inv_r + qy * cd) - alp5 * (z * y11 - q2 * z32))
        u[1] += f * (alp4 * 2.0 * xy * sd + d * x11 - alp5 * c * (x11 - q2 * x32))
        u[2] += f * (alp4 * (y * x11 + xy * cd) + alp5 * q * (c * et * x32 + xi * z32))
        u[3] += f * (alp4 * xi * inv_r3 * sd + xi * q * y32 * cd + alp5 * xi * (3.0 * c * et * inv_r5 - 2.0 * z32 - z0))
        u[4] += f * (alp4 * 2.0 * y0 * sd - d * inv_r3 + alp5 * c * inv_r3 * (1.0 - 3.0 * q2 * inv_r2))
        u[5] += f * (-alp4 * yy0 - alp5 * (c * et * qr - q * z0))
        u[6] += f * (alp4 * (q * inv_r3 + y0 * sdcd) + alp5 * (z * inv_r3 * cd + c * d * qr - q * z0 * sd))
        u[7] += f * (-alp4 * 2.0 * xi * ppy * sd - y * d * x32 + alp5 * c * ((y + 2.0 * q * sd) * x32 - y * q2 * x53))
        u[8] += f * (
            -alp4 * (xi * ppy * cd - x11 + y * y * x32)
            + alp5 * (c * ((d + 2.0 * q * cd) * x32 - y * et * q * x53) + xi * qqy)
        )
        u[9] += f * (-et * inv_r3 + y0 * cdcd - alp5 * (z * inv_r3 * sd - c * y * qr - y0 * sdsd + q * z0 * cd))
        u[10] += f * (alp4 * 2.0 * xi * ppz * sd - x11 + d * d * x32 - alp5 * c * ((d - 2.0 * q * cd) * x32 - d * q2 * x53))
        u[11] += f * (
            alp4 * (xi * ppz * cd + y * d * x32)
            + alp5 * (c * ((y - 2.0 * q * sd) * x32 + d * et * q * x53) + xi * qqz)
        )

    return u


def _singular_and_flags(xi1, xi2, et1, et2, q):
    """Identify edge singularities and negative-extension flags (Okada DC3D)."""
    singular = (q == 0.0) & (
        ((xi1 * xi2 <= 0.0) & (et1 * et2 == 0.0))
        | ((et1 * et2 <= 0.0) & (xi1 * xi2 == 0.0))
    )
    r12 = np.sqrt(xi1 * xi1 + et2 * et2 + q * q)
    r21 = np.sqrt(xi2 * xi2 + et1 * et1 + q * q)
    r22 = np.sqrt(xi2 * xi2 + et2 * et2 + q * q)
    kxi = (
        (xi1 < 0.0) & ((r21 + xi2) < _EPS),
        (xi1 < 0.0) & ((r22 + xi2) < _EPS),
    )
    ket = (
        (et1 < 0.0) & ((r12 + et2) < _EPS),
        (et1 < 0.0) & ((r22 + et2) < _EPS),
    )
    return singular, kxi, ket


def dc3d(
    alpha,
    x,
    y,
    z,
    depth,
    dip_deg,
    al1,
    al2,
    aw1,
    aw2,
    disl1,
    disl2,
    disl3=0.0,
) -> tuple[np.ndarray, ...]:
    """
    Vectorized Okada (1992) DC3D rectangular finite-fault solver.

    Parameters
    ----------
    alpha : float or array_like
        Medium constant ``(lam + mu) / (lam + 2 * mu)``.
    x, y, z : float or array_like
        Observation point coordinates in the Okada fault frame (``z <= 0``).
    depth : float or array_like
        Depth of the fault reference point (``depth >= 0``, positive downward).
    dip_deg : float or array_like
        Fault dip angle in degrees.
    al1, al2 : float or array_like
        Along-strike fault extent relative to reference point (``al1 <= al2``).
    aw1, aw2 : float or array_like
        Up-dip fault extent relative to reference point (``aw1 <= aw2``).
    disl1, disl2, disl3 : float or array_like
        Strike-slip (left-lateral +), dip-slip (reverse +), and tensile opening.

    Returns
    -------
    tuple of 12 np.ndarray
        ``(ux, uy, uz, uxx, uyx, uzx, uxy, uyy, uzy, uxz, uyz, uzz)`` matching
        NIED ``DC3D.f`` where ``uxy = du_x / dy``, ``uyx = du_y / dx``, etc.
    """
    (
        alpha_a, x_a, y_a, z_a, depth_a, dip_a,
        al1_a, al2_a, aw1_a, aw2_a, d1_a, d2_a, d3_a,
    ) = np.broadcast_arrays(
        np.asarray(alpha, dtype=np.float64),
        np.asarray(x, dtype=np.float64),
        np.asarray(y, dtype=np.float64),
        np.asarray(z, dtype=np.float64),
        np.asarray(depth, dtype=np.float64),
        np.asarray(dip_deg, dtype=np.float64),
        np.asarray(al1, dtype=np.float64),
        np.asarray(al2, dtype=np.float64),
        np.asarray(aw1, dtype=np.float64),
        np.asarray(aw2, dtype=np.float64),
        np.asarray(disl1, dtype=np.float64),
        np.asarray(disl2, dtype=np.float64),
        np.asarray(disl3, dtype=np.float64),
    )

    if np.any(z_a > 0.0):
        raise ValueError("Okada DC3D requires observation z <= 0 (half-space).")

    c0 = _dccon0(alpha_a, dip_a)
    sd = c0[5]
    cd = c0[6]

    use_d1 = bool(np.any(d1_a != 0.0))
    use_d2 = bool(np.any(d2_a != 0.0))
    use_d3 = bool(np.any(d3_a != 0.0))

    u = [np.zeros_like(x_a, dtype=np.float64) for _ in range(12)]
    if not (use_d1 or use_d2 or use_d3):
        return tuple(u)

    xi1 = np.where(np.abs(x_a - al1_a) < _EPS, 0.0, x_a - al1_a)
    xi2 = np.where(np.abs(x_a - al2_a) < _EPS, 0.0, x_a - al2_a)
    xis = (xi1, xi2)

    # Real-source contribution (d_src = depth + z)
    d_real = depth_a + z_a
    p_real = y_a * cd + d_real * sd
    q_real = y_a * sd - d_real * cd
    q_real = np.where(np.abs(q_real) < _EPS, 0.0, q_real)
    et1_real = np.where(np.abs(p_real - aw1_a) < _EPS, 0.0, p_real - aw1_a)
    et2_real = np.where(np.abs(p_real - aw2_a) < _EPS, 0.0, p_real - aw2_a)
    ets_real = (et1_real, et2_real)

    sing_real, kxi_real, ket_real = _singular_and_flags(xi1, xi2, et1_real, et2_real, q_real)

    for k in range(2):
        for j in range(2):
            sgn = 1.0 if (j + k) != 1 else -1.0
            c2 = _dccon2(xis[j], ets_real[k], q_real, sd, cd, kxi_real[k], ket_real[j])
            dua = _ua(c0, c2, d1_a, d2_a, d3_a, use_d1, use_d2, use_d3)
            for i in (0, 3, 6, 9):
                zsign = -1.0 if i == 9 else 1.0
                du0 = -dua[i]
                du1 = -dua[i + 1] * cd + dua[i + 2] * sd
                du2 = -dua[i + 1] * sd - dua[i + 2] * cd
                u[i] += sgn * zsign * du0
                u[i + 1] += sgn * zsign * du1
                u[i + 2] += sgn * zsign * du2

    # Image-source contribution (d_img = depth - z)
    d_img = depth_a - z_a
    p_img = y_a * cd + d_img * sd
    q_img = y_a * sd - d_img * cd
    q_img = np.where(np.abs(q_img) < _EPS, 0.0, q_img)
    et1_img = np.where(np.abs(p_img - aw1_a) < _EPS, 0.0, p_img - aw1_a)
    et2_img = np.where(np.abs(p_img - aw2_a) < _EPS, 0.0, p_img - aw2_a)
    ets_img = (et1_img, et2_img)

    sing_img, kxi_img, ket_img = _singular_and_flags(xi1, xi2, et1_img, et2_img, q_img)

    for k in range(2):
        for j in range(2):
            sgn = 1.0 if (j + k) != 1 else -1.0
            c2 = _dccon2(xis[j], ets_img[k], q_img, sd, cd, kxi_img[k], ket_img[j])
            dua = _ua(c0, c2, d1_a, d2_a, d3_a, use_d1, use_d2, use_d3)
            dub = _ub(c0, c2, d1_a, d2_a, d3_a, use_d1, use_d2, use_d3)
            duc = _uc(c0, c2, z_a, d1_a, d2_a, d3_a, use_d1, use_d2, use_d3)
            for i in (0, 3, 6, 9):
                ab0 = dua[i] + dub[i]
                ab1 = dua[i + 1] + dub[i + 1]
                ab2 = dua[i + 2] + dub[i + 2]
                du0 = ab0 + z_a * duc[i]
                du1 = (ab1 + z_a * duc[i + 1]) * cd - (ab2 + z_a * duc[i + 2]) * sd
                du2 = (ab1 - z_a * duc[i + 1]) * sd + (ab2 - z_a * duc[i + 2]) * cd
                if i == 9:
                    du0 = du0 + duc[0]
                    du1 = du1 + duc[1] * cd - duc[2] * sd
                    du2 = du2 - duc[1] * sd - duc[2] * cd
                u[i] += sgn * du0
                u[i + 1] += sgn * du1
                u[i + 2] += sgn * du2

    singular = sing_real | sing_img
    if np.any(singular):
        for i in range(12):
            u[i] = np.where(singular, 0.0, u[i])

    return tuple(u)


def _receiver_vectors(strike_deg: float, dip_deg: float, rake_deg: float):
    """Return ENU unit normal (footwall -> hanging wall) and slip vector."""
    s = math.radians(strike_deg)
    d = math.radians(dip_deg)
    r = math.radians(rake_deg)
    ss, cs = math.sin(s), math.cos(s)
    sd, cd = math.sin(d), math.cos(d)

    s_hat = np.array([ss, cs, 0.0], dtype=np.float64)
    d_hat = np.array([cs * cd, -ss * cd, -sd], dtype=np.float64)
    n_hat = np.array([cs * sd, -ss * sd, cd], dtype=np.float64)
    slip_vec = math.cos(r) * s_hat - math.sin(r) * d_hat
    return n_hat, slip_vec


def okada_dc3d_stress(
    obs_e_m,
    obs_n_m,
    obs_depth_m,
    patches: list[dict],
    mu_pa: float = 30e9,
    lam_pa: float = 30e9,
    chunk_size: int = 64,
) -> np.ndarray:
    """
    Sum the static ENU elastic stress tensor (Pa) from rectangular Okada patches.

    Each patch dict must provide ``x_e_m``, ``y_n_m``, ``center_depth_m``,
    ``length_m``, ``width_m``, ``strike_deg``, ``dip_deg``, ``rake_deg``, and
    ``slip_m`` (with optional ``disl3_m`` tensile opening defaulting to 0.0).

    Returns
    -------
    np.ndarray
        Array of shape ``(n_obs, 3, 3)`` with stress components in Pa in the
        ``(East, North, Up)`` basis (tension positive).
    """
    obs_e = np.atleast_1d(np.asarray(obs_e_m, dtype=np.float64))
    obs_n = np.atleast_1d(np.asarray(obs_n_m, dtype=np.float64))
    if obs_e.shape != obs_n.shape:
        raise ValueError("obs_e_m and obs_n_m must have the same shape.")
    n_obs = obs_e.size
    obs_e = obs_e.ravel()
    obs_n = obs_n.ravel()

    obs_d_arr = np.asarray(obs_depth_m, dtype=np.float64)
    if obs_d_arr.ndim == 0:
        z_obs = -np.abs(float(obs_d_arr))
    else:
        obs_d_flat = obs_d_arr.ravel()
        if obs_d_flat.size != n_obs:
            raise ValueError("obs_depth_m must be a scalar or match obs_e_m length.")
        z_obs = -np.abs(obs_d_flat)[None, :]

    sigma_total = np.zeros((n_obs, 3, 3), dtype=np.float64)
    if n_obs == 0 or not patches:
        return sigma_total

    alpha = (lam_pa + mu_pa) / (lam_pa + 2.0 * mu_pa)

    p_xe = np.array([p["x_e_m"] for p in patches], dtype=np.float64)
    p_yn = np.array([p["y_n_m"] for p in patches], dtype=np.float64)
    p_depth = np.array([p["center_depth_m"] for p in patches], dtype=np.float64)
    p_len = np.array([p["length_m"] for p in patches], dtype=np.float64)
    p_wid = np.array([p["width_m"] for p in patches], dtype=np.float64)
    p_strike = np.array([p["strike_deg"] for p in patches], dtype=np.float64)
    p_dip = np.array([p["dip_deg"] for p in patches], dtype=np.float64)
    p_rake = np.array([p["rake_deg"] for p in patches], dtype=np.float64)
    p_slip = np.array([p["slip_m"] for p in patches], dtype=np.float64)
    p_disl3 = np.array([p.get("disl3_m", 0.0) for p in patches], dtype=np.float64)

    rake_rad = np.deg2rad(p_rake)
    p_disl1 = p_slip * np.cos(rake_rad)
    p_disl2 = p_slip * np.sin(rake_rad)
    strike_rad = np.deg2rad(p_strike)
    p_ss = np.sin(strike_rad)
    p_cs = np.cos(strike_rad)

    for start in range(0, len(patches), chunk_size):
        sl = slice(start, start + chunk_size)
        ss = p_ss[sl, None]
        cs = p_cs[sl, None]

        de = obs_e[None, :] - p_xe[sl, None]
        dn = obs_n[None, :] - p_yn[sl, None]
        xx = de * ss + dn * cs
        yy = -de * cs + dn * ss

        half_l = 0.5 * p_len[sl, None]
        half_w = 0.5 * p_wid[sl, None]
        sd_patch = np.sin(np.deg2rad(p_dip[sl, None]))
        max_updip = np.where(sd_patch > 1e-12, p_depth[sl, None] / sd_patch, np.inf)
        aw1 = -half_w
        aw2 = np.minimum(half_w, np.maximum(aw1, max_updip))

        (
            _ux, _uy, _uz,
            uxx, uyx, uzx,
            uxy, uyy, uzy,
            uxz, uyz, uzz,
        ) = dc3d(
            alpha,
            xx,
            yy,
            z_obs,
            p_depth[sl, None],
            p_dip[sl, None],
            -half_l,
            half_l,
            aw1,
            aw2,
            p_disl1[sl, None],
            p_disl2[sl, None],
            p_disl3[sl, None],
        )

        # Rotate symmetric strain tensor from Okada fault frame into ENU:
        # E_enu = R @ E_fault @ R.T with R = [[ss, -cs, 0], [cs, ss, 0], [0, 0, 1]].
        # Computing strain before rotation avoids allocating full 3x3 nonsymmetric tensors.
        exx_f = uxx
        eyy_f = uyy
        ezz_f = uzz
        exy_f = 0.5 * (uxy + uyx)
        exz_f = 0.5 * (uxz + uzx)
        eyz_f = 0.5 * (uyz + uzy)

        ss2 = ss * ss
        cs2 = cs * cs
        sscs = ss * cs

        e_ee = ss2 * exx_f - 2.0 * sscs * exy_f + cs2 * eyy_f
        e_nn = cs2 * exx_f + 2.0 * sscs * exy_f + ss2 * eyy_f
        e_en = sscs * (exx_f - eyy_f) + (ss2 - cs2) * exy_f
        e_eu = ss * exz_f - cs * eyz_f
        e_nu = cs * exz_f + ss * eyz_f
        e_uu = ezz_f

        trace_term = lam_pa * (e_ee + e_nn + e_uu)
        two_mu = 2.0 * mu_pa

        sigma_total[:, 0, 0] += np.sum(trace_term + two_mu * e_ee, axis=0)
        sigma_total[:, 1, 1] += np.sum(trace_term + two_mu * e_nn, axis=0)
        sigma_total[:, 2, 2] += np.sum(trace_term + two_mu * e_uu, axis=0)
        s_en = np.sum(two_mu * e_en, axis=0)
        s_eu = np.sum(two_mu * e_eu, axis=0)
        s_nu = np.sum(two_mu * e_nu, axis=0)
        sigma_total[:, 0, 1] += s_en
        sigma_total[:, 1, 0] += s_en
        sigma_total[:, 0, 2] += s_eu
        sigma_total[:, 2, 0] += s_eu
        sigma_total[:, 1, 2] += s_nu
        sigma_total[:, 2, 1] += s_nu

    return sigma_total


def compute_okada_coulomb_dcfs(
    obs_e_m,
    obs_n_m,
    obs_depth_m,
    patches: list[dict],
    receiver_strike_deg: float = 355.0,
    receiver_dip_deg: float = 82.0,
    receiver_rake_deg: float = 180.0,
    mu_pa: float = 30e9,
    lam_pa: float = 30e9,
    friction: float = 0.4,
    chunk_size: int = 64,
) -> np.ndarray:
    """
    Compute static Coulomb failure stress change (dCFS, MPa) from Okada patches.

    Resolves the summed 3D elastic stress tensor onto a receiver plane specified
    by ``(receiver_strike_deg, receiver_dip_deg, receiver_rake_deg)`` in the
    Aki & Richards (2002) convention.
    """
    sigma = okada_dc3d_stress(
        obs_e_m,
        obs_n_m,
        obs_depth_m,
        patches,
        mu_pa=mu_pa,
        lam_pa=lam_pa,
        chunk_size=chunk_size,
    )
    if sigma.shape[0] == 0:
        return np.zeros(0, dtype=np.float64)

    n_hat, slip_vec = _receiver_vectors(
        receiver_strike_deg, receiver_dip_deg, receiver_rake_deg
    )
    traction = np.einsum("nij,j->ni", sigma, n_hat)
    tau = traction @ slip_vec
    sigma_n = traction @ n_hat
    return (tau + friction * sigma_n) / 1e6
