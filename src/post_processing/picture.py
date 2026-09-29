"""
    Trajectory picture
"""
def export_traj_picture(traj, file_name):
    file_name = file_name.replace('.nc', '_pic.png')    
    traj.plot(filename = file_name, fast=True)
    return

def export_traj_animation(traj, file_name):
    file_name = file_name.replace('.nc', '_anim.gif')    
    traj.animation(filename = file_name, fast=True)
    return