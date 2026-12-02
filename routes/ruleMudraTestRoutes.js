const express = require('express');
const axios = require('axios');

const router = express.Router();
const ADMIN_KEY = process.env.ADMIN_KEY || 'ratecut-admin';
const baseUrl = () => process.env.RULEMUDRA_BASE_URL || 'https://api-backend-web.rulemudra.com';

router.use((req, res, next) => {
  if (req.headers['x-admin-key'] !== ADMIN_KEY) return res.status(401).json({ success: false, message: 'Invalid x-admin-key' });
  next();
});

async function forward(res, method, path, data) {
  const key = "rm_live_002bee17d1587b20a18d14d240932f30";
  if (!key) return res.status(500).json({ success: false, message: 'RULEMUDRA_API_KEY is not set in config.env' });
  const t0 = Date.now();
  try {
    const r = await axios({
      method, url: `${baseUrl()}${path}`, data,
      headers: { 'x-api-key': key, 'Content-Type': 'application/json' },
      timeout: 90000, validateStatus: () => true,
    });
    res.status(200).json({ rulemudraHttpStatus: r.status, tookMs: Date.now() - t0, rulemudraResponse: r.data });
  } catch (e) {
    res.status(502).json({ success: false, tookMs: Date.now() - t0, message: e.message, code: e.code });
  }
}

router.get('/my-ip', async (req, res) => {
  try {
    const r = await axios.get('https://api.ipify.org?format=json', { timeout: 10000 });
    res.json({ outgoingIp: r.data.ip, note: 'Ask RuleMudra to allowlist this IP' });
  } catch (e) {
    res.status(502).json({ success: false, message: e.message });
  }
});

router.post('/offer', (req, res) => forward(res, 'post', '/partner/v1/offer', req.body));
router.get('/offer/:offerRef', (req, res) => forward(res, 'get', `/partner/v1/offer/${encodeURIComponent(req.params.offerRef)}`));
router.post('/bulk', (req, res) => forward(res, 'post', '/partner/v1/offer/bulk', req.body));
router.get('/batch/:batchRef', (req, res) => forward(res, 'get', `/partner/v1/offer/batch/${encodeURIComponent(req.params.batchRef)}`));

router.post('/lead/:leadId', async (req, res) => {
  try {
    const Lead = require('../models/leadModel');
    const { sendToRuleMudraOffer } = require('../services/lenderService');
    const lead = await Lead.findById(req.params.leadId);
    if (!lead) return res.status(404).json({ success: false, message: 'Lead not found' });
    const log = await sendToRuleMudraOffer(lead);
    res.json({ success: true, log });
  } catch (e) {
    res.status(500).json({ success: false, message: e.message });
  }
});

module.exports = router;
