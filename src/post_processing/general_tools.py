import numpy as np

from pyproj import Transformer
from shapely.geometry import Polygon, MultiPoint
"""
    General purpose function
"""
def extract_points(traj, plot_time = None) :
    if plot_time:
        res = traj.result.sel(time = plot_time)
    else:
        res = traj.result.isel(time = -1)
    
    lats = res.lat.values.flatten()
    lons = res.lon.values.flatten()
    return lats, lons


# =============== Transformers ============
# forward: 4326 -> 3857
FWD = Transformer.from_crs("EPSG:4326", "EPSG:3857", always_xy=True)

# inverse: 3857 -> 4326
INV = Transformer.from_crs("EPSG:3857", "EPSG:4326", always_xy=True)


def lonlat_to_meters(lons, lats):
    """
        Transform geographic lon/lat arrays to EPSG:3857 meters.
    """
    return FWD.transform(lons, lats)


def meters_to_lonlat(x, y):
    """
        Transform projected x/y arrays back to geographic lon/lat.
    """
    return INV.transform(x, y)


def compute_minimal_rectangle(lons, lats):
    """
        Return the minimal-area rotated rectangle as a lon/lat Polygon.
    """
    x, y = lonlat_to_meters(lons, lats)
    rect = MultiPoint(np.column_stack((x, y))).minimum_rotated_rectangle
    lon, lat = meters_to_lonlat(rect.exterior.xy[0], rect.exterior.xy[1])
    return Polygon(zip(lon, lat))



def rectangle_meshgrid(poly, nx, ny):
    """
        Create a regular grid over a rectangle polygon in the same projection.
    """
    coords = np.asarray(poly.exterior.coords[:-1])

    p0 = coords[0]
    p1 = coords[1]
    p3 = coords[3]

    v1 = p1 - p0
    v2 = p3 - p0

    u = np.linspace(0, 1, nx)
    v = np.linspace(0, 1, ny)
    U, V = np.meshgrid(u, v)

    X = p0[0] + U * v1[0] + V * v2[0]
    Y = p0[1] + U * v1[1] + V * v2[1]

    jacobian = abs(np.cross(np.append(v1, 0), np.append(v2, 0))[-1])
    cell_area = jacobian / ((nx - 1) * (ny - 1))

    return X, Y, cell_area


def minimal_rectangle_grid(lons, lats, nx, ny):
    """
        Compute the smallest rotated rectangle and its regular grid in projected coordinates.
    """
    x, y = lonlat_to_meters(lons, lats)
    rect = MultiPoint(np.column_stack((x, y))).minimum_rotated_rectangle
    X, Y, cell_area = rectangle_meshgrid(rect, nx, ny)
    return x, y, rect, X, Y, cell_area
