// Exclude the header. A worksheet can be sparse, so check its bounding box
// before the workbook reader builds a rectangular array.
export function limits(small = false) {
  const rows = small ? 2000 : 10000,
    cells = small ? 50000 : 250000,
    mb = small ? 1 : 5;
  const label = (v: number) => v.toLocaleString("en-US");
  return {
    rows,
    cells,
    bytes: mb * 1000000,
    guide:
      (small ? "CSV only" : "CSV or single-sheet XLSX") +
      " · " +
      label(rows) +
      " data rows, 100 columns, " +
      label(cells) +
      " data cells and " +
      mb +
      " MB per file.",
  };
}
export function screenSheet(xml: string) {
  const { rows, cells } = limits();
  let width = 0,
    height = 0,
    count = 0;
  for (const [, letters, num] of xml.matchAll(
    /\br\s*=\s*["']([a-z]+)(\d+)["']/gi,
  )) {
    let col = 0;
    for (const c of letters.toUpperCase())
      col = 26 * col + c.charCodeAt(0) - 64;
    width = Math.max(width, col);
    height = Math.max(height, Number(num));
    if (
      width > 100 ||
      height > rows + 1 ||
      width * (height - 1) > cells ||
      ++count > cells + 100
    )
      throw Error(
        "Worksheet is too large. Remove empty formatted rows and columns or split the export.",
      );
  }
}
