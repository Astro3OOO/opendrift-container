import geopandas as gpd

from shapely import points, Polygon, MultiPoint
from shapely import minimum_rotated_rectangle

from src.post_processing.general_tools import extract_points    

from pyproj import Transformer
# =============== Transformers ============
# forward: 4326 -> 3857
fwd = Transformer.from_crs("EPSG:4326", "EPSG:3857", always_xy=True)

# inverse: 3857 -> 4326
inv = Transformer.from_crs("EPSG:3857", "EPSG:4326", always_xy=True)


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