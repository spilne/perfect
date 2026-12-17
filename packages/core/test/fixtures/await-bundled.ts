import { succeed } from "../../src";
import "../../src/thenable";

console.log(await succeed(42));
