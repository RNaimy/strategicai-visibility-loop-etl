import { test } from "node:test";
import assert from "node:assert/strict";
import { parseCSV } from "../src/project.ts";
import { screenSheet, limits } from "../src/limits.ts";
for (const small of [true, false])
  test("Input boundaries " + limits(small).rows, () => {
    const cap = limits(small);
    const line = "a,".repeat(24) + "b\n";
    const text = line.repeat(cap.rows + 1);
    assert.equal(parseCSV(text, small).length, cap.rows + 1);
    assert.throws(() => parseCSV(text + line, small));
    assert.throws(() => parseCSV(text.replace("b\na", "b\nb,a"), small));
    assert.throws(() => parseCSV("x,".repeat(100) + "y\n", small));
  });
test("Reject sparse workbook dimensions before expansion", () => {
  screenSheet('<c r="Y10001"/>');
  for (const ref of ["Z10001", "A10002", "CW1", "XFD1048576"])
    assert.throws(() => screenSheet('<c r="' + ref + '"/>'));
});
