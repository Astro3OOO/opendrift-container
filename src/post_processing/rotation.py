import geopandas as gpd
from pyproj import Transformer

from shapely import points, Polygon, MultiPoint
from shapely import minimum_rotated_rectangle
from shapely.affinity import rotate

from src.post_processing.general_tools import extract_points    
from src.post_processing.rectangles import create_rectangle
import numpy as np


# =============== Transformers ============
# forward: 4326 -> 3857
fwd = Transformer.from_crs("EPSG:4326", "EPSG:3857", always_xy=True)

# inverse: 3857 -> 4326
inv = Transformer.from_crs("EPSG:3857", "EPSG:4326", always_xy=True)

def compute_rotated(lons, lats, angle, start):
    """
        INPUT : longitude coords, latitude coords (np.array or list);
                angle of rotation (degrees);
                start point (point of rotation) in (lon, lat) format.
        OUTPUT : double of lists (5 coodrinates of rectangle vertexes).
    """
    
    # transform to meters
    x, y = fwd.transform(lons, lats)
    # rotate perpendicular to north        
    rotated = rotate(MultiPoint(list(zip(x,y))), angle, origin=points(start))
    # extract coords
    coords_rotated = np.array([(p.x, p.y) for p in rotated.geoms])
    # define rectangle boundaries
    rect = create_rectangle(coords_rotated[:,1], coords_rotated[:,0])
    # rotate back
    rect_rotated = rotate(rect, -angle, origin=points(start))
    # transform to degrees
    coords_rect = inv.transform(rect_rotated.exterior.xy[0], rect_rotated.exterior.xy[1])
    return coords_rect

def export_rotated(traj, file_name):
    from src.post_processing.statistics import export_statistics
    
    stats = export_statistics(traj)
    mean_angle = stats['Angle to North ']['Mean']
    
    times = []
    rectangles = []
    
    lat0, lon0 = extract_points(traj, traj.result.time.values[0])
    start = fwd.transform(lon0[0], lat0[0])
    
    for time in traj.result.time.values[1:]:
        lats, lons = extract_points(traj, time)
        
        coords_rect = compute_rotated(lons, lats, mean_angle, start)
        
        times.append(time)
        rectangles.append(Polygon(points(coords_rect[0], coords_rect[1])))

    gdf = gpd.GeoDataFrame({'time':times, 'geometry':rectangles}, crs="EPSG:4326") 
            
    file_name = file_name.replace('.nc', '_rotated_rectangle.geojson')  
    gdf.to_file(file_name, driver="GeoJSON")
    return

def compute_minimal(lons, lats):    
    """
        INPUT : longitude coords, latitude coords (np.array or list).
        OUTPUT : double of lists (5 coodrinates of rectangle vertexes).
    """

    # transform to meters    
    x, y = fwd.transform(lons, lats)
    # detect minimal area rectangle boundaries
    rect = minimum_rotated_rectangle(MultiPoint(points(x, y))) 
    # transform vertexes to degrees
    coords = inv.transform(rect.exterior.xy[0],
                            rect.exterior.xy[1])
    return coords

def export_minimal(traj, file_name):
    
    times = []
    rectangles = []
    
    for time in traj.result.time.values[1:]:
        lats, lons = extract_points(traj, time)
        
        coords = compute_minimal(lons, lats)
        
        times.append(time)
        rectangles.append(Polygon(points(coords[0], coords[1])))
    
    gdf = gpd.GeoDataFrame({'time':times, 'geometry':rectangles}, crs="EPSG:4326") 

    file_name = file_name.replace('.nc', '_minimal_rectangle.geojson')  
    gdf.to_file(file_name, driver="GeoJSON")
    return

def rectangle_meshgrid(poly, nx, ny):
    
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

    return X, Y