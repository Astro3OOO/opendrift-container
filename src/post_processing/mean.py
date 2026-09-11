def export_mean_trajectory(traj, file_name):
    dmean = traj.result.mean('trajectory', skipna=True)
    
    size = traj.result.trajectory.size
    dmean = dmean.assign_coords(trajectory=size).expand_dims(dim='trajectory')
    
    file_name = file_name.replace('.nc', '_mean.nc')  
    
    dmean.to_netcdf(file_name)
    return