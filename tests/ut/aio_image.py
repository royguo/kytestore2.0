"""Create disposable, empty AIO images for process tests."""
def create_image(path, mib=128):
    with path.open("xb") as stream:
        stream.truncate(mib << 20)
    return path
