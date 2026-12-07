"""Tile this run's log consoles in the work area of the launch monitor."""
import ctypes
from ctypes import wintypes


def tiles(area, count):
    """Divide a monitor work area into an even grid of console tiles."""
    left, top, right, bottom = area
    columns = min(count, 2 if right - left >= bottom - top else 1)
    rows = (count + columns - 1) // columns
    result = []
    for i in range(count):
        row, column = divmod(i, columns)
        n = min(columns, count - row * columns)
        x = left + (right - left) * column // n
        y = top + (bottom - top) * row // rows
        width = left + (right - left) * (column + 1) // n - x
        height = top + (bottom - top) * (row + 1) // rows - y
        result.append((x, y, width, height))
    return result


def work_area():
    """Return the foreground monitor's work-area bounds on Windows."""
    class MonitorInfo(ctypes.Structure):
        _fields_ = [('size', wintypes.DWORD), ('screen', wintypes.RECT),
                    ('work', wintypes.RECT), ('flags', wintypes.DWORD)]

    user = ctypes.windll.user32
    user.SetProcessDPIAware()
    user.GetForegroundWindow.restype = wintypes.HWND
    user.MonitorFromWindow.argtypes = [wintypes.HWND, wintypes.DWORD]
    user.MonitorFromWindow.restype = wintypes.HANDLE
    monitor = user.MonitorFromWindow(user.GetForegroundWindow(), 2)
    info = MonitorInfo()
    info.size = ctypes.sizeof(info)
    user.GetMonitorInfoW.argtypes = [wintypes.HANDLE, ctypes.POINTER(MonitorInfo)]
    if not user.GetMonitorInfoW(monitor, ctypes.byref(info)):
        raise ctypes.WinError()
    return info.work.left, info.work.top, info.work.right, info.work.bottom


def place_console(title, x, y, width, height):
    """Name and position the current console window in the requested tile."""
    user = ctypes.windll.user32
    kernel = ctypes.windll.kernel32
    user.SetProcessDPIAware()
    kernel.SetConsoleTitleW(title)
    kernel.GetConsoleWindow.restype = wintypes.HWND
    window = kernel.GetConsoleWindow()
    user.ShowWindow(wintypes.HWND(window), 9)
    if not user.SetWindowPos(wintypes.HWND(window), None, x, y, width, height, 0x0014):
        raise ctypes.WinError()
