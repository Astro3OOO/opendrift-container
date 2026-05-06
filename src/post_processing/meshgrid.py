
def rectangle_meshgrid(poly: Polygon, nx: int, ny: int):
    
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
X, Y  = rectangle_meshgrid(rect, 10, 10)
LON, LAT = inv.transform(X, Y)