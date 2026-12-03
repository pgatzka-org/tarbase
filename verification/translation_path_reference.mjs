import { JSONPath } from 'jsonpath-plus';
import fs from 'node:fs';
import crypto from 'node:crypto';
const dir = process.argv[2];
const out = {};
for (const f of process.argv.slice(3)) {
  const json = JSON.parse(fs.readFileSync(`${dir}/${f}.json`, 'utf8'));
  const res = {};
  for (const p of json.translations) {
    let ptrs = [];
    try {
      JSONPath({ path: p, json, resultType: 'all', callback: r => { ptrs.push(r.pointer + '=' + (typeof r.value === 'string' ? r.value : '<' + typeof r.value + '>')); } });
    } catch (e) { res[p] = 'ERROR ' + e.message; continue; }
    ptrs.sort();
    res[p] = { count: ptrs.length, hash: crypto.createHash('md5').update(ptrs.join('\n')).digest('hex') };
  }
  out[f] = res;
}
console.log(JSON.stringify(out, null, 1));
