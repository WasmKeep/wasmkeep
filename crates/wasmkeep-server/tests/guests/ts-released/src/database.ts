import { db } from "@wasmkeep/sdk";
export default db.define({ migrations: ["CREATE TABLE a (x INTEGER)"] });
