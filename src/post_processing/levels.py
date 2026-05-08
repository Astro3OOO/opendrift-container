import geopandas as gpd
import numpy as np

from shapely import points, Polygon, MultiPoint
from shapely import minimum_rotated_rectangle

from src.post_processing.general_tools import extract_points   
from src.post_processing.minimal import compute_minimal 

from pyproj import Transformer
# =============== Transformers ============
# forward: 4326 -> 3857
fwd = Transformer.from_crs("EPSG:4326", "EPSG:3857", always_xy=True)

# inverse: 3857 -> 4326
inv = Transformer.from_crs("EPSG:3857", "EPSG:4326", always_xy=True)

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

def export_levels(traj, file_name, levels:dict|None):
    from src.post_processing.rectangles import rectangle_meshgrid

    times = []
    rectangles = []
    lvl = []
    
    if levels is None:
        levels = {'100%':1,
                  '95%':0.95,
                  '68%':0.68}
    
    for time in traj.result.time.values[1:]:
        lats, lons = extract_points(traj, time)
        nx = 5
        ny = 5
        
        # project coords to meters and build egular grid
        x, y = fwd.transform(lons, lats)
        rect = minimum_rotated_rectangle(MultiPoint(points(x, y))) 
        X, Y, cell_area  = rectangle_meshgrid(rect, nx, ny)
        
        grid_density, particle_density, cdf = compute_denstities(x, y, X, Y, cell_area)
        
        for lev, val in levels.items():
            if val >= 1:
                coords = compute_minimal(lons, lats)
            else:
                x_new, y_new = apply_kde(x, y, 
                                         grid_density, particle_density,
                                         cdf, val)
                lon_new, lat_new = inv.transform(x_new, y_new)
                coords = compute_minimal(lon_new, lat_new)
            times.append(time)
            rectangles.append(Polygon(points(coords[0], coords[1])))
            lvl.append(lev)
    
    gdf = gpd.GeoDataFrame({'time':times, 'level':lvl, 'geometry':rectangles}, crs="EPSG:4326") 

    file_name = file_name.replace('.nc', '_levels.geojson')  
    gdf.to_file(file_name, driver="GeoJSON")
    return