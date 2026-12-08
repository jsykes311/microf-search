'use strict';

const get = id => document.getElementById(id);
let options = [];
let enabled = false;
let busy = false;
let batchKey = crypto.randomUUID();
let reportRevision = 0;
let reportLoading = false;

async function request(path, init) {
  const response = await fetch(path, {...init, cache: 'no-store', mode: 'same-origin'});
  const payload = await response.json();
  if (!response.ok) throw new Error(typeof payload.detail === 'string' ? payload.detail : 'Request failed.');
  return payload;
}

function message(text, error = false) {
  get('status').textContent = text;
  get('status').toggleAttribute('data-error', error);
}

function preview() {
  const selected = options.find(template => template.key === get('template').value);
  get('preview').textContent = selected
    ? selected.subject + '\n\n' + selected.body.replaceAll('{{first_name}}', 'Avery')
    : 'Choose a notice template.';
  get('send').disabled = busy || !enabled || !selected;
}

async function loadBatches(selected = get('batches').value) {
  const data = await request('/api/notices');
  options = data.templates;
  enabled = data.sending;
  const template = get('template').value;
  get('template').replaceChildren(new Option('Choose a template', ''), ...options.map(
    item => new Option(item.key + ' · ' + item.version, item.key)
  ));
  get('template').value = options.some(item => item.key === template) ? template : '';
  get('batches').replaceChildren(new Option('Select a batch', ''), ...data.batches.map(batch => new Option(
    new Date(batch.created * 1000).toLocaleString() + ' · ' + batch.template + ' · ' + batch.recipients + ' rows · ' + batch.actor,
    batch.id
  )));
  get('batches').value = data.batches.some(batch => batch.id === selected) ? selected : '';
  preview();
}

async function loadReport(selectionChanged = false) {
  if (reportLoading && !selectionChanged) return;
  const id = get('batches').value;
  const revision = ++reportRevision;
  if (selectionChanged) {
    get('download').hidden = true;
    get('report').replaceChildren();
    get('metrics').textContent = id ? 'Loading report…' : '';
  }
  if (!id) { reportLoading = false; return; }
  reportLoading = true;
  try {
    const data = await request('/api/notices/' + id);
    if (revision !== reportRevision) return;
    const counts = data.counts;
    const count = key => counts[key] || 0;
    const delivered = count('delivered') + count('complaint');
    const bounced = count('hard bounce') + count('soft bounce') + count('bounce');
    const accepted = count('accepted') + count('delayed') + delivered + bounced;
    const rate = n => accepted ? (100 * n / accepted).toFixed(1) + '%' : 'pending';
    get('metrics').textContent = [
      'Delivered ' + delivered + ' (' + rate(delivered) + ')',
      'Bounced ' + bounced + ' (' + rate(bounced) + ')',
      'Queued ' + (count('queued') + count('sending')),
      'Awaiting delivery ' + (count('accepted') + count('delayed')),
      'Unconfirmed ' + count('unconfirmed'),
      'Rejected ' + count('rejected'),
      'Invalid addresses ' + count('invalid address')
    ].join(' · ');
    const fragment = document.createDocumentFragment();
    for (const result of data.rows) {
      const row = document.createElement('tr');
      for (const value of [result.position, result.email, result.state]) row.insertCell().textContent = value;
      fragment.append(row);
    }
    get('report').replaceChildren(fragment);
    get('download').href = '/api/notices/' + id + '/report.csv';
    get('download').hidden = false;
  } catch (error) {
    if (revision === reportRevision) {
      get('metrics').textContent = error.message;
      get('download').hidden = true;
    }
  } finally {
    if (revision === reportRevision) reportLoading = false;
  }
}

get('template').onchange = () => { batchKey = crypto.randomUUID(); preview(); };
get('file').onchange = () => { batchKey = crypto.randomUUID(); };
get('batches').onchange = () => loadReport(true);
get('upload').onsubmit = async event => {
  event.preventDefault();
  if (busy || !enabled) return;
  const body = new FormData(event.target);
  body.set('batch_key', batchKey);
  busy = true;
  get('file').disabled = get('template').disabled = true;
  preview();
  try {
    const {id} = await request('/api/notices', {method:'POST', body});
    get('file').value = '';
    batchKey = crypto.randomUUID();
    message('Batch received. Check the report for delivery results.');
    await loadBatches(id);
    await loadReport(true);
  } catch (error) {
    message(error.message, true);
  } finally {
    busy = false;
    get('file').disabled = get('template').disabled = false;
    preview();
  }
};
loadBatches().then(() => message(enabled ? 'Live SES sending enabled.' : 'Live sending is disabled. Existing reports remain available.'))
  .catch(error => message(error.message, true));
setInterval(() => { if (!document.hidden) loadReport(); }, 5000);
