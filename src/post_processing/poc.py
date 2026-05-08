from src.post_processing.general_tools import extract_points, minimal_rectangle_grid
import numpy as np
from shapely.geometry import Polygon, Point
import geopandas as gpd
import pandas as pd
from shapely.ops import unary_union
import logging
import json


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

'''
    Probability of containment rectangles
'''

def _merge_polygons_by_level(gdf, colorscale=None):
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
        logging.error(f'Error occurred: {e}')
        return

    level_to_color = {i: colors[i] for i in range(len(levels))}
    n_levels = len(levels) - 1

    level_indices = np.full(values.shape, -1)
    level_indices[values <= levels[0]] = 0
    for i in range(n_levels):
        mask = (values >= levels[i]) & (values < levels[i + 1])
        level_indices[mask] = i + 1

    polygons_list = []
    for i in set(level_indices.tolist()):
        lvl = polygons[level_indices == i]
        merged = unary_union(lvl)
        polygons_list.append({'geometry': merged, 'level': i})

    gdf_merged = gpd.GeoDataFrame(polygons_list, crs=gdf.crs)
    gdf_merged['color'] = gdf_merged['level'].map(level_to_color)
    return gdf_merged[['geometry', 'color']]


def _compute_poc(df):
    area = df.geometry.area
    dc = df['values'] / area
    dg = np.sum(df['values']) / np.sum(area)
    r = dc / dg
    return 1 - np.exp(-r)


def _build_poc_grid(x_t, y_t, X=None, Y=None):
    all_points = [Point(x, y) for x, y in zip(x_t, y_t)]

    if X is None or Y is None:
        max_x, min_x = x_t.max(), x_t.min()
        max_y, min_y = y_t.max(), y_t.min()
        x = np.linspace(min_x - 1.0, max_x + 1.0, 10)
        y = np.linspace(min_y - 1.0, max_y + 1.0, 10)
        X, Y = np.meshgrid(x, y)

    n, m = X.shape
    polygons = []
    dens = []
    for i in range(n - 1):
        for j in range(m - 1):
            coords = [
                (X[i][j], Y[i][j]),
                (X[i][j + 1], Y[i][j + 1]),
                (X[i + 1][j + 1], Y[i + 1][j + 1]),
                (X[i + 1][j], Y[i + 1][j]),
                (X[i][j], Y[i][j])
            ]
            poly = Polygon(coords)
            polygons.append(poly)
            dens.append(sum(poly.contains(pt) for pt in all_points))

    gdf = gpd.GeoDataFrame({'geometry': polygons, 'values': dens}, crs="EPSG:3857")
    gdf['poc'] = _compute_poc(gdf)
    return gdf[gdf['values'] != 0].reset_index(drop=True)


def compute_poc_rectangle(x, y, colorscale, X=None, Y=None):
    gdf = _build_poc_grid(x, y, X, Y)
    return _merge_polygons_by_level(gdf.copy(), colorscale)


def export_poc_geojson(traj, file_name, plot_time=None):
    with open('DATA/colorscale.json', 'r') as f:
        data = json.load(f)
    colorscale = data.get('POC')

    all_gdf = []
    for time in traj.result.time.values[1:]:
        lats, lons = extract_points(traj, time)

        nx = 10
        ny = 10
        x, y, _, X, Y, _ = minimal_rectangle_grid(lons, lats, nx, ny)

        gdf = compute_poc_rectangle(x, y, colorscale, X, Y)
        
        gdf['time'] = time
        all_gdf.append(gdf)

    gdf_merged = gpd.GeoDataFrame(pd.concat(all_gdf, ignore_index=True), crs="EPSG:3857")
    gdf_merged = gdf_merged.to_crs(epsg=4326)

    file_name = file_name.replace('.nc', '_poc.geojson')
    gdf_merged.to_file(file_name, driver="GeoJSON")
    return