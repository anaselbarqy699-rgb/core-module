// Assignment 2 - Node.js
// Part 1: Node.js Core Modules

const path = require("path");
const fs = require("fs");
const os = require("os");
const { EventEmitter } = require("events");
const { pipeline } = require("stream");
const { promisify } = require("util");
const zlib = require("zlib");
const http = require("http");

const pipelineAsync = promisify(pipeline);

// 1
function showCurrentPaths() {
  console.log({ File: __filename, Dir: __dirname });
}

// 2
function getFileName(filePath) {
  return path.basename(filePath);
}

// 3
function buildPath({ dir, name, ext }) {
  return path.join(dir, name + ext);
}

// 4
function getExtension(filePath) {
  return path.extname(filePath);
}

// 5
function parseFilePath(filePath) {
  const parsedPath = path.parse(filePath);
  return { Name: parsedPath.name, Ext: parsedPath.ext };
}

// 6
function isAbsolutePath(filePath) {
  return path.isAbsolute(filePath);
}

// 7
function joinSegments(...segments) {
  return path.join(...segments);
}

// 8
function resolvePath(relativePath) {
  return path.resolve(relativePath);
}

// 9
function joinTwoPaths(firstPath, secondPath) {
  return path.join(firstPath, secondPath);
}

// 10
async function deleteFile(filePath) {
  await fs.promises.unlink(filePath);
  console.log(`${path.basename(filePath)} is deleted.`);
}

// 11
function createFolder(folderPath) {
  fs.mkdirSync(folderPath, { recursive: true });
  console.log("Success");
}

// 12
const emitter = new EventEmitter();

emitter.on("start", () => {
  console.log("Welcome event triggered!");
});

// 13
emitter.on("login", (username) => {
  console.log(`User logged in: ${username}`);
});

function login(username) {
  emitter.emit("login", username);
}

// 14
function readFileSyncAndLog(filePath) {
  const content = fs.readFileSync(filePath, "utf8");
  console.log(content);
}

// 15
async function writeFileAsync(filePath, content) {
  await fs.promises.writeFile(filePath, content, "utf8");
}

// 16
function pathExists(targetPath) {
  return fs.existsSync(targetPath);
}

// 17
function getSystemInfo() {
  return { Platform: os.platform(), Arch: os.arch() };
}

// 18
function readInChunks(filePath) {
  const readable = fs.createReadStream(filePath, { encoding: "utf8" });

  readable.on("data", (chunk) => {
    console.log(chunk);
  });

  readable.on("error", (error) => {
    console.error(error.message);
  });
}

// 19
async function copyUsingStreams(sourcePath, destinationPath) {
  await pipelineAsync(
    fs.createReadStream(sourcePath),
    fs.createWriteStream(destinationPath)
  );

  console.log("File copied using streams");
}

// 20
async function compressFile(sourcePath, destinationPath) {
  await pipelineAsync(
    fs.createReadStream(sourcePath),
    zlib.createGzip(),
    fs.createWriteStream(destinationPath)
  );

  console.log("File compressed successfully.");
}


// Part 2: Simple CRUD Operations Using HTTP

const USERS_FILE = path.join(__dirname, "users.json");

async function readUsers() {
  try {
    const data = await fs.promises.readFile(USERS_FILE, "utf8");
    return JSON.parse(data);
  } catch (error) {
    if (error.code === "ENOENT") {
      return {};
    }
    throw error;
  }
}

async function writeUsers(users) {
  await fs.promises.writeFile(
    USERS_FILE,
    JSON.stringify(users, null, 2),
    "utf8"
  );
}

function readRequestBody(req) {
  return new Promise((resolve, reject) => {
    let body = "";

    req.on("data", (chunk) => {
      body += chunk;
    });

    req.on("end", () => {
      try {
        resolve(body ? JSON.parse(body) : {});
      } catch {
        reject(new Error("Invalid JSON body"));
      }
    });

    req.on("error", reject);
  });
}

function sendJson(res, statusCode, data) {
  res.writeHead(statusCode, {
    "Content-Type": "application/json"
  });

  res.end(JSON.stringify(data));
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, "http://localhost");
    const routeParts = url.pathname.split("/").filter(Boolean);

    // POST /user
    if (req.method === "POST" && url.pathname === "/user") {
      const body = await readRequestBody(req);
      const { name, age, email } = body;

      if (!name || age === undefined || !email) {
        return sendJson(res, 400, {
          message: "Name, age and email are required."
        });
      }

      const users = await readUsers();

      for (const id in users) {
        if (users[id].email === email) {
          return sendJson(res, 409, {
            message: "Email already exists."
          });
        }
      }

      let newId = 1;

      while (users[String(newId)]) {
        newId++;
      }

      users[String(newId)] = {
        id: newId,
        name,
        age,
        email
      };

      await writeUsers(users);

      return sendJson(res, 201, {
        message: "User added successfully."
      });
    }

    // GET /user
    if (req.method === "GET" && url.pathname === "/user") {
      const users = await readUsers();
      const result = [];

      for (const id in users) {
        result.push(users[id]);
      }

      return sendJson(res, 200, result);
    }

    if (routeParts[0] === "user" && routeParts.length === 2) {
      const id = routeParts[1];

      // GET /user/:id
      if (req.method === "GET") {
        const users = await readUsers();

        if (!users[id]) {
          return sendJson(res, 404, {
            message: "User not found."
          });
        }

        return sendJson(res, 200, users[id]);
      }

      // PATCH /user/:id
      if (req.method === "PATCH") {
        const body = await readRequestBody(req);
        const users = await readUsers();

        if (!users[id]) {
          return sendJson(res, 404, {
            message: "User ID not found."
          });
        }

        if (body.email !== undefined) {
          for (const userId in users) {
            if (userId !== id && users[userId].email === body.email) {
              return sendJson(res, 409, {
                message: "Email already exists."
              });
            }
          }
        }

        if (body.name !== undefined) {
          users[id].name = body.name;
        }

        if (body.age !== undefined) {
          users[id].age = body.age;
        }

        if (body.email !== undefined) {
          users[id].email = body.email;
        }

        await writeUsers(users);

        return sendJson(res, 200, {
          message: "User updated successfully."
        });
      }

      // DELETE /user/:id
      if (req.method === "DELETE") {
        const users = await readUsers();

        if (!users[id]) {
          return sendJson(res, 404, {
            message: "User ID not found."
          });
        }

        delete users[id];

        await writeUsers(users);

        return sendJson(res, 200, {
          message: "User deleted successfully."
        });
      }
    }

    return sendJson(res, 404, {
      message: "Route not found."
    });

  } catch (error) {
    const statusCode =
      error.message === "Invalid JSON body" ? 400 : 500;

    return sendJson(res, statusCode, {
      message: error.message
    });
  }
});

server.listen(3000, () => {
  console.log("Server is running on http://localhost:3000");
});


// Optional Testing Calls
// Uncomment only the function you want to test.

// showCurrentPaths();
// console.log(getFileName("/user/files/report.pdf"));
// console.log(buildPath({ dir: "/folder", name: "app", ext: ".js" }));
// console.log(getExtension("/docs/readme.md"));
// console.log(parseFilePath("/home/app/main.js"));
// console.log(isAbsolutePath("/home/user/file.txt"));
// console.log(joinSegments("src", "components", "App.js"));
// console.log(resolvePath("./index.js"));
// console.log(joinTwoPaths("/folder1", "folder2/file.txt"));
// deleteFile("./old.txt");
// createFolder("./new-folder");
// emitter.emit("start");
// login("Ahmed");
// readFileSyncAndLog("./notes.txt");
// writeFileAsync("./async.txt", "Async save");
// console.log(pathExists("./notes.txt"));
// console.log(getSystemInfo());
// readInChunks("./big.txt");
// copyUsingStreams("./source.txt", "./dest.txt");
// compressFile("./data.txt", "./data.txt.gz