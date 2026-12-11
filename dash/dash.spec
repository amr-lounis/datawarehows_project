# PyInstaller build of the dashboard, tuned for a small single file. Run build.bat.
from PyInstaller.utils.hooks import collect_submodules

# not needed to run the dashboard
EXCLUDES = [
    'numpy', 'pandas', 'polars', 'pyarrow', 'scipy', 'duckdb', 'matplotlib', 'PIL',
    'IPython', 'jupyter_client', 'ipykernel', 'ipywidgets', 'notebook', 'nbformat',
    'tkinter', 'unittest', 'pydoc_data', 'lib2to3', 'sqlite3', 'curses',
    'pytest', 'setuptools', 'pip', 'wheel', 'pkg_resources',
    # the server is local plain http: no TLS (saves OpenSSL, about 2 MB)
    'ssl', '_ssl', '_hashlib',
    'dash.testing', 'plotly.express', 'plotly.figure_factory', 'plotly.matplotlylib',
]
# files packaged by the dash/plotly hooks that are never served
UNUSED_FILES = ('.map', '.d.ts', '.ts', '.tsx', '.md', '.ipynb', '.pyi', '.R', '.jl', '.dev.js')
UNUSED_FOLDERS = ('plotly/package_data/datasets/', 'plotly/labextension/', 'dash/labextension/',
                  'dash/nbextension/', 'dash/testing/')
# only used by features the dashboard does not have: Jupyter widgets, math in
# Markdown, DataTable, and React versions other than Dash's default
UNUSED_PARTS = ('plotly/package_data/widgetbundle.js', 'dash/dcc/async-mathjax.js',
                'dash/dash_table/async-', 'dash/dash_table/commons.js',
                '@16.', '@18.2.', '@19.')
# part of Windows 10 and later
WINDOWS_DLLS = ('ucrtbase.dll', 'api-ms-win-', 'libcrypto-3.dll', 'libssl-3.dll')


def needed(entry):
    name = entry[0].replace('\\', '/')
    return not (name.endswith(UNUSED_FILES)
                or any(part in name for part in UNUSED_FOLDERS + UNUSED_PARTS)
                or name.rsplit('/', 1)[-1].startswith(WINDOWS_DLLS))


a = Analysis(
    ['main_dash.py'],
    datas=[('assets', 'assets'), ('data/cube_data.csv', 'data')],
    # plotly imports its figure classes by name at run time
    hiddenimports=collect_submodules('plotly.graph_objs'),
    excludes=EXCLUDES,
    optimize=2,  # drop docstrings (plotly's are very large)
)
a.datas = [entry for entry in a.datas if needed(entry)]
a.binaries = [entry for entry in a.binaries if needed(entry)]
pyz = PYZ(a.pure)
exe = EXE(
    pyz, a.scripts, a.binaries, a.datas,
    name='dash',
    console=True,  # closing the window stops the dashboard
    upx=True,      # used only if upx.exe is found
)
