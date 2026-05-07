from src.post_processing.general_tools import extract_points
import numpy as np
from shapely import points, Polygon
import geopandas as gpd
from shapely.ops import unary_union
import logging
import json


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

'''
    Probability of containtement rectangles
'''

def _merge_polygons_by_level(gdf, colorscale = None):
    
    if not colorscale:
        return
    
    levels = colorscale.get("levels")
    colors = colorscale.get("colors")
    
    if not levels or not colors:
        return

    try:
        values = gdf['poc']
        polygons = gdf['geometry']
    except Exception as e:
        logging.error(f'Error occure: {e}')
        return
    
    level_to_color = {i: colors[i] for i in range(len(levels))}
    n_levels = len(levels) - 1
    
    level_indices = np.full(values.shape, -1) # prevent NaN error

    level_indices[values <= levels[0]] = 0
    for i in range(n_levels):
        mask = (values >= levels[i]) & (values < levels[i + 1])
        level_indices[mask] = i + 1
    
    polygons_list = []

    for i in set(level_indices.tolist()):
        lvl = polygons[level_indices == i]
        merged = unary_union(lvl)
        polygons_list.append({'geometry': merged, 'level': i})

    gdf_merged = gpd.GeoDataFrame(polygons_list, crs="EPSG:4326")
    gdf_merged['color'] = gdf_merged['level'].map(level_to_color)
    gdf_merged = gdf_merged[['geometry', 'color']]
    
    return gdf_merged

def _compute_poc(df):   
    # calc area of each cell
    area = df.to_crs(epsg=3857)['geometry'].area
    # find relative value to cell size
    dc = df['values'] / area
    # find absolute value to all are size
    dg = sum(df['values']) / sum(area)
    # calc the quoient relative/absolute
    r = dc/dg 
    return 1 - np.exp(-r)


def _build_poc_grid(lat_t, lon_t, LON = None, LAT = None):
    
    all_points = points(lon_t, lat_t)
    
    if LAT is None or LON is None:
        #define boarder
        max_lat, min_lat = lat_t.max(), lat_t.min()
        max_lon, min_lon = lon_t.max(), lon_t.min()
        # linearspaces for regular grid cells
        lat = np.linspace(min_lat - 0.00001, max_lat + 0.00001, 10)
        lon = np.linspace(min_lon - 0.00001, max_lon + 0.00001, 10)
        
        LON, LAT = np.meshgrid(lon, lat)
    
    n, m = LON.shape
    
    polygons = []
    dens = []
    for i in range(n - 1):
        for j in range(m - 1):
            # add polygons to plot (on map used XY projection : (lon, lat))
            cord_lst = [
                (LON[i][j], LAT[i][j]),
                (LON[i][j+1], LAT[i][j+1]),
                (LON[i+1][j+1], LAT[i+1][j+1]),
                (LON[i+1][j], LAT[i+1][j]),
                (LON[i][j], LAT[i][j])
            ]
            poly = Polygon(cord_lst)
            polygons.append(poly)
            # dens.append(sum(poly.contains(points)))
            dens.append(sum(poly.contains(all_points)))

    # store results in dataframe
    gdf = gpd.GeoDataFrame({'geometry':polygons, 'values':dens}, crs="EPSG:4326")
    gdf['poc'] = _compute_poc(gdf)
    
    gdf = gdf[gdf['values'] != 0].reset_index()
        
    return gdf

def compute_poc_rectangle(lats, lons, colorscale, LON = None, LAT = None):
    gdf = _build_poc_grid(lats, lons, 10, LON, LAT)
    
    poc_gdf = _merge_polygons_by_level(gdf.copy(), colorscale)
    return poc_gdf

def export_poc_geojson(traj, file_name, plot_time = None):
    lats, lons = extract_points(traj, plot_time)
        
    with open('DATA/colorscale.json', 'r') as f:
        data = json.load(f)
        
    colorscale = data.get('POC')
    
    gdf_merged = compute_poc_rectangle(lats, lons, colorscale)
    
    file_name = file_name.replace('.nc', '_poc.geojson')    
    gdf_merged.to_file(file_name, driver="GeoJSON")
    return