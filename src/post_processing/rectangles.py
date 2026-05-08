from src.post_processing.general_tools import extract_points
import geopandas as gpd
from shapely.geometry import Polygon
import pandas as pd
import numpy as np

"""
    Probability rectangles
"""
def create_rectangle(lats, lons):    
    max_lat, min_lat = lats.max(), lats.min()
    max_lon, min_lon = lons.max(), lons.min()
    
    coords = [(min_lon, min_lat), (max_lon, min_lat),
              (max_lon, max_lat), (min_lon, max_lat), (min_lon, min_lat)]
    
    return Polygon(coords)

def export_rectangles(traj, file_name):
    times = []
    rectangles = []
    
    for time in traj.result.time.values[1:]:
        if pd.to_datetime(time).minute == 0:    # optional, ensure we select only round hours
            plot_time = slice(traj.result.time.values[0], time)
            times.append(time)
            lats, lons = extract_points(traj, plot_time)
            rectangles.append(create_rectangle(lats, lons))
    
    gdf = gpd.GeoDataFrame({'time':times, 'geometry':rectangles}, crs="EPSG:4326") 
            
    file_name = file_name.replace('.nc', '_rectangles.geojson')  
    gdf.to_file(file_name, driver="GeoJSON")
    return

def rectangle_meshgrid(poly, nx, ny):
    """
        INPUT: Polygon object (rectangle), any projection;
               number of grid steps x-axis, number opf grid steps y-axis.
        OUTPUT: Meshgrid points of X and Y in same projection;
                area of a single cell in given units. 
    """
    
    coords = np.array(poly.exterior.coords[:-1])  # remove duplicate last point

    # Choose one corner (0), and two adjacent ones (1, 3)
    p0 = coords[0]
    p1 = coords[1]
    p3 = coords[3]

    # Edge vectors
    v1 = p1 - p0  # along width
    v2 = p3 - p0  # along height

    # Parameter space
    u = np.linspace(0, 1, nx)
    v = np.linspace(0, 1, ny)
    U, V = np.meshgrid(u, v)

    # Map to actual coordinates
    X = p0[0] + U * v1[0] + V * v2[0]
    Y = p0[1] + U * v1[1] + V * v2[1]
    
    # Jacobian (parallelogram area)
    jacobian = abs(np.cross(np.append(v1,0), np.append(v2,0))[-1])

    # Cell area
    cell_area = jacobian / ((nx - 1) * (ny - 1))

    return X, Y, cell_area