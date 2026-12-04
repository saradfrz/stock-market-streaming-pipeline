import itertools
import unittest
from scripts.terminal_layout import tiles


class LayoutTests(unittest.TestCase):
    def test_tiles_cover_work_area_without_overlap(self):
        for area, count in itertools.product(
                [(0, 0, 1920, 1040), (-1365, 30, 0, 767), (0, 0, 900, 1600)], (2, 8)):
            left, top, right, bottom = area
            rects = tiles(area, count)
            self.assertEqual(len(rects), count)
            self.assertEqual(sum(w*h for x, y, w, h in rects), (right-left)*(bottom-top))
            for x, y, w, h in rects:
                self.assertTrue(left <= x < x+w <= right and top <= y < y+h <= bottom)
            for (x,y,w,h), (u,v,a,b) in itertools.combinations(rects, 2):
                self.assertTrue(x+w <= u or u+a <= x or y+h <= v or v+b <= y)
