from pathlib import Path

from openpyxl import Workbook

folder = Path("test-output")
folder.mkdir(exist_ok=True)
wb = Workbook()
wb.active.append(["Landing page", "Sessions", "Engaged sessions", "Key events"])
wb.active.append(["/one", 50, 30, 2])
wb.active.append(["/three", 12, 8, 1])
wb.save(folder / "sample.xlsx")
wb.active.append(["/unsafe", "=1+1", 0, 0])
wb.save(folder / "formula.xlsx")
