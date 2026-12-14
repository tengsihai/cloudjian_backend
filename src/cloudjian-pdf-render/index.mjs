/**
 * Event：HTML → PDF（cloudjian-pdf-render-api）。
 *
 * 只由 cloudjian-export-pdf-run-api 同步调用：
 *   { html_key, pdf_key, title } → 读 S3 HTML → Puppeteer 打印 A4 PDF → 写 S3 → { bytes }
 * 不读笔记、不判权限、不写任务表。
 */
import fs from 'node:fs/promises';
import path from 'node:path';
import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import chromium from '@sparticuz/chromium';
import puppeteer from 'puppeteer-core';

const BUCKET = process.env.DATA_BUCKET;
const REGION = process.env.AWS_REGION || 'ap-northeast-1';
const s3 = new S3Client({ region: REGION });

function assertKey(value, { pdf = false } = {}) {
  if (typeof value !== 'string' || !value.startsWith('exports/') || value.includes('..')) {
    throw new Error('invalid_key');
  }
  if (pdf && !value.endsWith('.pdf')) {
    throw new Error('invalid_pdf_key');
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

export const handler = async (event) => {
  const htmlKey = event?.html_key;
  const pdfKey = event?.pdf_key;
  const title = event?.title || '';
  assertKey(htmlKey);
  assertKey(pdfKey, { pdf: true });
  if (!BUCKET) {
    throw new Error('missing_bucket');
  }

  const object = await s3.send(new GetObjectCommand({ Bucket: BUCKET, Key: htmlKey }));
  const html = await object.Body.transformToString('utf-8');

  const tmpHtml = path.join('/tmp', `pdf-${Date.now()}-${process.pid}.html`);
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
    await page.goto(`file://${tmpHtml}`, { waitUntil: 'load', timeout: 30000 });
    try {
      await page.waitForFunction('window.__pdfReady === true', { timeout: 20000 });
    } catch {
      // 渲染脚本失败时按已加载内容出图，避免整单失败。
    }

    const pdf = await page.pdf({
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
    return { bytes: pdf.length };
  } finally {
    await browser.close().catch(() => undefined);
    await fs.unlink(tmpHtml).catch(() => undefined);
  }
};
