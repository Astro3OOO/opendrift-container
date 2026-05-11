import geopandas as gpd
import numpy as np

from shapely import points, Polygon

from src.post_processing.general_tools import extract_points, meters_to_lonlat, minimal_rectangle_grid
from src.post_processing.minimal import compute_minimal 

def compute_denstities(x, y, X, Y, cell_area):
    from scipy.stats import gaussian_kde

    data = np.array([x, y]) # shape (2, N)
    kde = gaussian_kde(data)
    positions = np.vstack([X.ravel(), Y.ravel()])
    
    grid_density = np.sort(kde(positions))[::-1]
    cdf = np.cumsum(grid_density) * cell_area
    cdf /= cdf[-1]

    particle_density = kde(np.vstack([x, y]))
    
    return grid_density, particle_density, cdf

def apply_kde(x, y, grid_density, particle_density, cdf, level):
    thr = grid_density[np.searchsorted(cdf, level)]
    mask = particle_density >= thr
    x_new, y_new = x[mask], y[mask]
    return x_new, y_new

def export_levels(traj, file_name, levels:dict|None = None):
    times = []
    rectangles = []
    lvl = []
    
    if levels is None:
        levels = {'100%':1,
                  '95%':0.95,
                  '68%':0.68}
    
    for time in traj.result.time.values[1:]:
        lats, lons = extract_points(traj, time)
        nx = 10
        ny = 10
        
        x, y, _, X, Y, cell_area = minimal_rectangle_grid(lons, lats, nx, ny)
        grid_density, particle_density, cdf = compute_denstities(x, y, X, Y, cell_area)
        
        for lev, val in levels.items():
            if val >= 1:
                coords = compute_minimal(lons, lats)
            else:
                x_new, y_new = apply_kde(x, y, 
                                         grid_density, particle_density,
                                         cdf, val)
                lon_new, lat_new = meters_to_lonlat(x_new, y_new)
                coords = compute_minimal(lon_new, lat_new)
            times.append(time)
            rectangles.append(Polygon(points(coords[0], coords[1])))
            lvl.append(lev)
    
    gdf = gpd.GeoDataFrame({'time':times, 'level':lvl, 'geometry':rectangles}, crs="EPSG:4326") 

    file_name = file_name.replace('.nc', '_levels.geojson')  
    gdf.to_file(file_name, driver="GeoJSON")
    return