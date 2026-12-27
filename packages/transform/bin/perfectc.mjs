#!/usr/bin/env node
import { compileFiles } from "../dist/compiler.js";

try {
  compileFiles(process.argv.slice(2));
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
