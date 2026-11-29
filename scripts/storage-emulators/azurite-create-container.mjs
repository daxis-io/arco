// Creates the Azure conformance container in Azurite, then stays up so that
// `docker compose up --wait azurite-init` returns only once it exists.
//
// Azurite does not create containers on demand and the object_store Azure
// client has no container API, so this signs one Create Container request
// with Azurite's well-known development account. That account and key are
// public emulator constants (they also ship in object_store), not secrets.
// Uses only the Node.js standard library in the Azurite image.

import { createHmac } from "node:crypto";
import { writeFileSync } from "node:fs";

const ACCOUNT = "devstoreaccount1";
const ACCOUNT_KEY =
  "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
const API_VERSION = "2021-08-06";
const READY_FILE = "/tmp/arco-container-ready";

const endpoint = (
  process.env.AZURITE_BLOB_ENDPOINT ?? `http://127.0.0.1:10000/${ACCOUNT}`
).replace(/\/+$/, "");
const container = process.env.ARCO_EMULATOR_CONTAINER ?? "arco-conformance";

function sharedKeyAuthorization(method, url, headers) {
  // Create Container has no body or standard conditional headers, so every
  // standard field is empty (see the Azure Storage Shared Key specification).
  const standard = [method, "", "", "", "", "", "", "", "", "", "", ""];
  const canonicalHeaders = Object.keys(headers)
    .filter((name) => name.startsWith("x-ms-"))
    .sort()
    .map((name) => `${name}:${headers[name]}\n`)
    .join("");
  // Path-style emulator URLs already start with the account name, and the
  // canonical resource prefixes it once more.
  const query = [...url.searchParams.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([name, value]) => `\n${name.toLowerCase()}:${value}`)
    .join("");
  const stringToSign = `${standard.join("\n")}\n${canonicalHeaders}/${ACCOUNT}${url.pathname}${query}`;
  const signature = createHmac("sha256", Buffer.from(ACCOUNT_KEY, "base64"))
    .update(stringToSign, "utf8")
    .digest("base64");
  return `SharedKey ${ACCOUNT}:${signature}`;
}

async function createContainer() {
  const url = new URL(`${endpoint}/${container}?restype=container`);
  const headers = {
    "x-ms-date": new Date().toUTCString(),
    "x-ms-version": API_VERSION,
  };
  const response = await fetch(url, {
    method: "PUT",
    headers: { ...headers, authorization: sharedKeyAuthorization("PUT", url, headers) },
  });
  const body = await response.text();
  if (response.status === 201) {
    return "created";
  }
  if (response.status === 409 && body.includes("ContainerAlreadyExists")) {
    return "already exists";
  }
  throw new Error(`Create Container returned ${response.status}: ${body}`);
}

const deadline = Date.now() + 60_000;
for (;;) {
  try {
    const outcome = await createContainer();
    console.log(`Azurite container '${container}' ${outcome} at ${endpoint}`);
    break;
  } catch (error) {
    if (Date.now() > deadline || !(error instanceof TypeError)) {
      // TypeError is a connection failure (Azurite still starting); any HTTP
      // error is a real failure and must not be retried into a false green.
      console.error(`failed to create Azurite container '${container}':`, error);
      process.exit(1);
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
}

writeFileSync(READY_FILE, `${container}\n`);
process.on("SIGTERM", () => process.exit(0));
process.on("SIGINT", () => process.exit(0));
setInterval(() => {}, 1 << 30);
