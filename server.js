const appInsights = require("applicationinsights");
if (process.env.APPLICATIONINSIGHTS_CONNECTION_STRING) {
  appInsights.setup(process.env.APPLICATIONINSIGHTS_CONNECTION_STRING)
    .setAutoCollectRequests(true)
    .setAutoCollectDependencies(true)
    .setAutoCollectExceptions(true)
    .start();
}

const express = require("express");
const cors = require("cors");
const sql = require("mssql");
const multer = require("multer");
const { DefaultAzureCredential } = require("@azure/identity");
const { BlobServiceClient } = require("@azure/storage-blob");
const { QueueClient } = require("@azure/storage-queue");
const { AppConfigurationClient } = require("@azure/app-configuration");

const app = express();
app.use(cors());
app.use(express.json());

const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 5 * 1024 * 1024 } // 5 MB max
});

const credential = new DefaultAzureCredential();
const STORAGE_ACCOUNT = process.env.STORAGE_ACCOUNT_NAME;
const APPCONFIG_ENDPOINT = process.env.APP_CONFIG_ENDPOINT;

// --- Azure SQL Database (credentials injected via Key Vault References!) ---
let poolPromise;
async function getPool() {
  if (!poolPromise) {
    poolPromise = sql.connect({
      server: process.env.SQL_SERVER,
      database: process.env.SQL_DB,
      user: process.env.SQL_USER,
      password: process.env.SQL_PASSWORD,
      options: { encrypt: true, trustServerCertificate: false }
    }).then(async (pool) => {
      await pool.request().query(`
        IF OBJECT_ID('dbo.Tasks', 'U') IS NULL
        CREATE TABLE dbo.Tasks (
          Id INT IDENTITY(1,1) PRIMARY KEY,
          Title NVARCHAR(150) NOT NULL,
          FileName NVARCHAR(260) NULL,
          CreatedAt DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
        );
      `);
      return pool;
    });
  }
  return poolPromise;
}

// --- Optional Azure App Configuration (graceful fallback) ---
async function getAppConfig() {
  let title = "CloudTask — 3-Tier Azure App";
  let fileUploadEnabled = true;
  let connected = false;
  if (APPCONFIG_ENDPOINT) {
    try {
      const client = new AppConfigurationClient(APPCONFIG_ENDPOINT, credential);
      const t = await client.getConfigurationSetting({ key: "CloudTask:AppTitle" });
      if (t?.value) title = t.value;
      try {
        const ff = await client.getConfigurationSetting({ key: ".appconfig.featureflag/FileUpload" });
        if (ff?.value) fileUploadEnabled = Boolean(JSON.parse(ff.value).enabled);
      } catch (_) {}
      connected = true;
    } catch (e) {
      console.error("AppConfig fallback:", e.message);
    }
  }
  return { title, fileUploadEnabled, connected };
}

// --- Health Check ---
app.get("/health", (req, res) => {
  res.json({
    status: "ok",
    tier: "Tier 2 - Azure App Service",
    time: new Date().toISOString()
  });
});

// --- Live Service Status & App Config ---
app.get("/api/config", async (req, res) => {
  const cfg = await getAppConfig();
  res.json({
    title: cfg.title,
    fileUploadEnabled: cfg.fileUploadEnabled,
    services: {
      sqlConfigured: Boolean(process.env.SQL_SERVER && process.env.SQL_PASSWORD),
      blobQueueConfigured: Boolean(STORAGE_ACCOUNT),
      appConfigConnected: cfg.connected,
      appInsightsActive: Boolean(process.env.APPLICATIONINSIGHTS_CONNECTION_STRING)
    }
  });
});

// --- GET all tasks from Azure SQL ---
app.get("/api/tasks", async (req, res) => {
  try {
    const pool = await getPool();
    const result = await pool.request()
      .query("SELECT Id, Title, FileName, CreatedAt FROM dbo.Tasks ORDER BY Id DESC");
    res.json(result.recordset);
  } catch (err) {
    console.error("GET /api/tasks error:", err);
    res.status(500).json({ error: err.message });
  }
});

// --- POST task (+ optional Blob file upload + Queue message) ---
app.post("/api/tasks", upload.single("file"), async (req, res) => {
  try {
    const title = (req.body.title || "").trim();
    if (!title) return res.status(400).json({ error: "Task title is required" });

    let savedFileName = null;

    // 1. Upload file to PRIVATE Blob Storage via Managed Identity
    if (req.file && STORAGE_ACCOUNT) {
      const safeName = `${Date.now()}-${req.file.originalname.replace(/[^a-zA-Z0-9._-]/g, "_")}`;
      const blobService = new BlobServiceClient(
        `https://${STORAGE_ACCOUNT}.blob.core.windows.net`,
        credential
      );
      const container = blobService.getContainerClient("attachments");
      const blockBlob = container.getBlockBlobClient(safeName);
      await blockBlob.uploadData(req.file.buffer, {
        blobHTTPHeaders: { blobContentType: req.file.mimetype }
      });
      savedFileName = safeName;
    }

    // 2. Insert row into Azure SQL Database
    const pool = await getPool();
    const result = await pool.request()
      .input("Title", sql.NVarChar(150), title)
      .input("FileName", sql.NVarChar(260), savedFileName)
      .query(`
        INSERT INTO dbo.Tasks (Title, FileName)
        OUTPUT INSERTED.Id, INSERTED.Title, INSERTED.FileName, INSERTED.CreatedAt
        VALUES (@Title, @FileName)
      `);
    const created = result.recordset[0];

    // 3. Push event to Storage Queue (triggers Azure Function!)
    if (STORAGE_ACCOUNT) {
      try {
        const queueClient = new QueueClient(
          `https://${STORAGE_ACCOUNT}.queue.core.windows.net/task-notifications`,
          credential
        );
        const msg = JSON.stringify({ event: "TaskCreated", id: created.Id, title, fileName: savedFileName });
        await queueClient.sendMessage(Buffer.from(msg).toString("base64"));
      } catch (qe) {
        console.error("Queue send warning:", qe.message);
      }
    }

    res.status(201).json(created);
  } catch (err) {
    console.error("POST /api/tasks error:", err);
    res.status(500).json({ error: err.message });
  }
});

// --- GET private file attachment via Managed Identity ---
app.get("/api/files/:name", async (req, res) => {
  try {
    if (!STORAGE_ACCOUNT) return res.status(404).send("Storage not configured");
    const blobService = new BlobServiceClient(
      `https://${STORAGE_ACCOUNT}.blob.core.windows.net`,
      credential
    );
    const blob = blobService.getContainerClient("attachments").getBlobClient(req.params.name);
    const download = await blob.download(0);
    res.setHeader("Content-Type", download.contentType || "application/octet-stream");
    res.setHeader("Content-Disposition", `attachment; filename="${req.params.name}"`);
    download.readableStreamBody.pipe(res);
  } catch (err) {
    res.status(404).json({ error: "File not found" });
  }
});

// --- DELETE task from Azure SQL ---
app.delete("/api/tasks/:id", async (req, res) => {
  try {
    const id = Number(req.params.id);
    const pool = await getPool();
    await pool.request().input("Id", sql.Int, id).query("DELETE FROM dbo.Tasks WHERE Id = @Id");
    res.status(204).send();
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

const port = process.env.PORT || 8080;
app.listen(port, () => console.log(`CloudTask API running on port ${port}`));
