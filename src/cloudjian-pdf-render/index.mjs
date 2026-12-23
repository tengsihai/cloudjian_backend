/**
 * Event：HTML → PDF（cloudjian-pdf-render-api）。
 *
 * 只由 cloudjian-export-pdf-run-api 同步调用：
 *   { owner_uuid, html_key, pdf_key, title } → 读 S3 HTML → Puppeteer 打印 A4 PDF → 写 S3 → { bytes }
 * 不读笔记、不判权限、不写任务表。
 */
import fs from 'node:fs/promises';
import path from 'node:path';
import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import chromium from '@sparticuz/chromium';
import puppeteer from 'puppeteer-core';

const BUCKET = process.env.DATA_BUCKET;
const REGION = process.env.AWS_REGION || 'ap-northeast-1';
const CDN_DOMAIN = process.env.CDN_DOMAIN || '';
const CDN_HOST = (() => {
  const raw = CDN_DOMAIN.trim();
  if (!raw) return '';
  try {
    return new URL(raw.includes('://') ? raw : `https://${raw}`).hostname.toLowerCase();
  } catch {
    return '';
  }
})();
const s3 = new S3Client({ region: REGION });
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const ULID_RE = /^[0-9A-HJKMNP-TV-Z]{26}$/;
const WAIT_BUDGET_MS = 15000;
const PDF_PRINT_TIMEOUT_MS = 25000;
let coldStart = true;

// 渲染页只允许读取：本次临时 HTML、/opt 层内脚本/样式/字体、CDN 公开图片。
// 其余请求（外网、内网、其它 file:// 路径、非公开资源）一律中止，作为渲染侧最后一道出站边界。
function requestAllowed(rawUrl, htmlPath) {
  let parsed;
  try {
    parsed = new URL(rawUrl);
  } catch {
    return false;
  }
  if (parsed.protocol === 'data:' || parsed.protocol === 'about:') return true;
  if (parsed.protocol === 'file:') {
    let pathname;
    try {
      pathname = decodeURIComponent(parsed.pathname);
    } catch {
      return false;
    }
    return pathname === htmlPath || pathname.startsWith('/opt/');
  }
  if (parsed.protocol === 'https:') {
    if (!CDN_HOST || parsed.hostname.toLowerCase() !== CDN_HOST) return false;
    return /^\/users\/[^/]+\/assets\/public\//.test(parsed.pathname);
  }
  return false;
}

function invalidInput(message) {
  const error = new Error(message);
  error.name = 'InvalidInput';
  return error;
}

function assertKey(value, ownerUuid, { pdf = false } = {}) {
  if (typeof ownerUuid !== 'string' || !UUID_RE.test(ownerUuid)) {
    throw invalidInput('invalid_owner');
  }
  if (typeof value !== 'string' || value.includes('..')) {
    throw invalidInput(pdf ? 'invalid_pdf_key' : 'invalid_key');
  }
  const parts = value.split('/');
  if (pdf) {
    if (
      parts.length !== 3 ||
      parts[0] !== 'exports' ||
      parts[1] !== ownerUuid ||
      !parts[2].endsWith('.pdf') ||
      !/^[0-9A-HJKMNP-TV-Z]{26}-\d{13}\.pdf$/.test(parts[2])
    ) {
      throw invalidInput('invalid_pdf_key');
    }
    return;
  }
  if (
    parts.length !== 4 ||
    parts[0] !== 'exports' ||
    parts[1] !== ownerUuid ||
    parts[2] !== 'tmp' ||
    !parts[3].endsWith('.html') ||
    !ULID_RE.test(parts[3].slice(0, -5))
  ) {
    throw invalidInput('invalid_key');
  }
}

function escapeHtml(value) {
  return String(value || '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;');
}

function footerTemplate(title) {
  const text = escapeHtml(String(title || '').slice(0, 80));
  return `<div style="width:100%;padding:0 16mm;font-size:8px;color:#6b7280;font-family:sans-serif;display:flex;justify-content:space-between;">
    <span>${text}</span>
    <span><span class="pageNumber"></span> / <span class="totalPages"></span></span>
  </div>`;
}

export const handler = async (event, context) => {
  const started = Date.now();
  const cold = coldStart;
  coldStart = false;
  let bytes = 0;
  let status = 'done';
  let errorCode = null;
  let reason;
  let configError = false;
  let blockedRequests = 0;
  try {
    const ownerUuid = event?.owner_uuid;
    const htmlKey = event?.html_key;
    const pdfKey = event?.pdf_key;
    const title = event?.title || '';
    assertKey(htmlKey, ownerUuid);
    assertKey(pdfKey, ownerUuid, { pdf: true });
    if (!BUCKET) {
      throw invalidInput('missing_bucket');
    }

    const object = await s3.send(new GetObjectCommand({ Bucket: BUCKET, Key: htmlKey }));
    const html = await object.Body.transformToString('utf-8');

    const tmpHtml = path.join('/tmp', `${htmlKey.split('/').pop().slice(0, -5)}.html`);
    await fs.writeFile(tmpHtml, html, 'utf-8');

    const executablePath = await chromium.executablePath();
    const browser = await puppeteer.launch({
      args: [
        ...chromium.args,
        '--no-sandbox',
        '--disable-setuid-sandbox',
        '--disable-dev-shm-usage',
        '--allow-file-access-from-files',
        '--hide-scrollbars',
        '--font-render-hinting=none',
      ],
      defaultViewport: { width: 1280, height: 1600 },
      executablePath,
      headless: true,
    });

    try {
      const page = await browser.newPage();
      await page.setRequestInterception(true);
      page.on('request', (request) => {
        if (requestAllowed(request.url(), tmpHtml)) {
          request.continue().catch(() => undefined);
        } else {
          blockedRequests += 1;
          request.abort('blockedbyclient').catch(() => undefined);
        }
      });
      const waitStarted = Date.now();
      try {
        await page.goto(`file://${tmpHtml}`, { waitUntil: 'domcontentloaded', timeout: 8000 });
      } catch {
        // 页面加载超时仍继续等待已渲染内容，避免整单失败。
      }
      const remaining = Math.max(1000, WAIT_BUDGET_MS - (Date.now() - waitStarted));
      try {
        await page.waitForFunction('window.__pdfReady === true', { timeout: remaining });
      } catch {
        // 渲染脚本失败或等待超时：按已加载内容出图，避免整单失败。
      }

      const pdf = await page.pdf({
        timeout: PDF_PRINT_TIMEOUT_MS,
        format: 'A4',
        printBackground: true,
        preferCSSPageSize: true,
        displayHeaderFooter: true,
        headerTemplate: '<span></span>',
        footerTemplate: footerTemplate(title),
        margin: { top: '18mm', bottom: '20mm', left: '16mm', right: '16mm' },
      });

      await s3.send(
        new PutObjectCommand({
          Bucket: BUCKET,
          Key: pdfKey,
          Body: pdf,
          ContentType: 'application/pdf',
          CacheControl: 'private, no-store',
          Tagging: 'cj:retention=1d',
        }),
      );
      bytes = pdf.length;
      return { bytes };
    } finally {
      await browser.close().catch(() => undefined);
      await fs.unlink(tmpHtml).catch(() => undefined);
    }
  } catch (err) {
    status = 'failed';
    configError = err?.name === 'NoSuchBucket' || err?.Code === 'NoSuchBucket' || err?.message === 'missing_bucket';
    errorCode = configError ? 'S3_CONFIG_ERROR' : 'PDF_RENDER_FAILED';
    reason = configError
      ? (err?.message === 'missing_bucket' ? 'missing_bucket' : 'NoSuchBucket')
      : (err?.name === 'InvalidInput' ? err.message : (err?.name || 'Error'));
    throw err;
  } finally {
    const line = {
      level: status === 'done' ? 'INFO' : 'ERROR',
      route_key: 'EVENT pdf_render',
      status,
      error_code: errorCode,
      request_id: context?.awsRequestId || '',
      size_bytes: bytes,
      ms: Math.max(0, Date.now() - started),
      cold,
    };
    if (reason) {
      line.reason = reason;
    }
    if (blockedRequests > 0) {
      line.blocked_requests = blockedRequests;
    }
    const metricDefs = [];
    if (configError) {
      line.S3ConfigError = 1;
      metricDefs.push({ Name: 'S3ConfigError', Unit: 'Count' });
    }
    if (status === 'failed') {
      line.PdfRenderFailed = 1;
      metricDefs.push({ Name: 'PdfRenderFailed', Unit: 'Count' });
    }
    if (metricDefs.length > 0) {
      line._aws = {
        Timestamp: Date.now(),
        CloudWatchMetrics: [
          {
            Namespace: 'cloudjian',
            Dimensions: [[]],
            Metrics: metricDefs,
          },
        ],
      };
    }
    console.log(JSON.stringify(line));
  }
};
