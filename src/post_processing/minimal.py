import geopandas as gpd

from shapely import Polygon

from src.post_processing.general_tools import extract_points, compute_minimal_rectangle


def compute_minimal(lons, lats):    
    """
        INPUT : longitude coords, latitude coords (np.array or list).
        OUTPUT : double of lists (5 coodrinates of rectangle vertexes).
    """

    rect = compute_minimal_rectangle(lons, lats)
    return rect.exterior.xy[0], rect.exterior.xy[1]

def export_minimal(traj, file_name):
    
    times = []
    rectangles = []
    
    for time in traj.result.time.values[1:]:
        lats, lons = extract_points(traj, time)
        
        coords = compute_minimal(lons, lats)
        
        times.append(time)
        rectangles.append(Polygon(zip(coords[0], coords[1])))
    
    gdf = gpd.GeoDataFrame({'time':times, 'geometry':rectangles}, crs="EPSG:4326") 

    file_name = file_name.replace('.nc', '_minimal_rectangle.geojson')  
    gdf.to_file(file_name, driver="GeoJSON")
    return