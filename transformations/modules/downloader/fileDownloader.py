import urllib
import shutil
import os

def downFromUrl(url: str, dirPath: str, fileName: str):
    response = urllib.request.urlOpen(url)
    os.makedirs(dirPath, exist_ok=True)

    with open(os.path.join(dirPath, fileName), 'wb') as f:
        shutil.copyfileobj(response, f)