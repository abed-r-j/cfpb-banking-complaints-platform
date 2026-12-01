// Builds the technical report by filling the lecturer's Word template.
//
//   node build_report.js "<path to the template .docx>" [output .docx] [--public]
//
// The template itself is not part of this repository. Its styles, numbering,
// footer and page setup are kept; only the body of word/document.xml is
// replaced by the content of content.js. Run finalize.ps1 afterwards: Word
// updates the table of contents and exports the PDF.
"use strict";

const fs = require("fs");
const path = require("path");

let JSZip;
try {
  JSZip = require("jszip");
} catch {
  JSZip = require("../../presentation/build/node_modules/jszip");
}

const content = require("./content.js");

const REPORT_DIR = path.resolve(__dirname, "..");
const FLAGS = process.argv.slice(2).filter((a) => a.startsWith("-"));
const UNKNOWN = FLAGS.filter((a) => a !== "--public");
if (UNKNOWN.length) {
  console.error(`unknown option ${UNKNOWN.join(" ")} (the only option is --public)`);
  process.exit(1);
}
const ARGS = process.argv.slice(2).filter((a) => !a.startsWith("-"));
const TEMPLATE = ARGS[0];
// With report/build/private.json present the copy holds the student IDs and
// goes to report/submission/, which Git ignores. With --public, or without
// that file, the IDs stay in brackets and the copy is the one kept in Git.
const NAME = "CFPB_Complaints_Platform_Group11_Report.docx";
const DEFAULT_OUTPUT = content.withStudentIds ? path.join(REPORT_DIR, "submission", NAME) : path.join(REPORT_DIR, NAME);
const OUTPUT = path.resolve(ARGS[1] || DEFAULT_OUTPUT);
if (!TEMPLATE || !fs.existsSync(TEMPLATE)) {
  console.error('Usage: node build_report.js "<template .docx>" [output .docx]');
  process.exit(1);
}

const TEXT_WIDTH = 9792; // twentieths of a point: page 12240 minus two margins of 1224
const EMU_PER_INCH = 914400;
const BULLET_NUM_ID = 99;

const esc = (s) => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

// Inline markup to runs: **bold** and `code`.
function runs(text, { bold = false, size = null } = {}) {
  const out = [];
  const re = /(\*\*[^*]+\*\*|`[^`]+`)/g;
  for (const part of String(text).split(re)) {
    if (!part) continue;
    let b = bold;
    let code = false;
    let t = part;
    if (part.startsWith("**")) {
      b = true;
      t = part.slice(2, -2);
    } else if (part.startsWith("`")) {
      code = true;
      t = part.slice(1, -1);
    }
    const props = [];
    if (code) props.push('<w:rFonts w:ascii="Consolas" w:hAnsi="Consolas" w:cs="Consolas"/>');
    if (b) props.push("<w:b/>");
    const sz = code ? (size ? size - 2 : 21) : size;
    if (sz) props.push(`<w:sz w:val="${sz}"/><w:szCs w:val="${sz}"/>`);
    const rPr = props.length ? `<w:rPr>${props.join("")}</w:rPr>` : "";
    out.push(`<w:r>${rPr}<w:t xml:space="preserve">${esc(t)}</w:t></w:r>`);
  }
  return out.join("");
}

const para = (inner, pPr = "") => `<w:p>${pPr ? `<w:pPr>${pPr}</w:pPr>` : ""}${inner}</w:p>`;
const styled = (style, text, extra = "") => para(runs(text), `<w:pStyle w:val="${style}"/>${extra}`);
const pageBreak = () => para('<w:r><w:br w:type="page"/></w:r>');
const empty = () => para("");

function tableXml(widths, head, rows, size = 20) {
  // A short table is kept on one page: every row but the last stays with the next one.
  const keepTogether = rows.length <= 8;
  const total = widths.reduce((a, b) => a + b, 0);
  if (total !== TEXT_WIDTH) throw new Error(`table widths sum to ${total}, expected ${TEXT_WIDTH}`);
  const border = (side) => `<w:${side} w:val="single" w:sz="4" w:space="0" w:color="D9D9D9"/>`;
  const cell = (text, w, header, keep) =>
    `<w:tc><w:tcPr><w:tcW w:w="${w}" w:type="dxa"/>` +
    (header ? '<w:shd w:val="clear" w:color="auto" w:fill="F2F2F2"/>' : "") +
    '<w:tcMar><w:top w:w="80" w:type="dxa"/><w:left w:w="100" w:type="dxa"/><w:bottom w:w="80" w:type="dxa"/><w:right w:w="100" w:type="dxa"/></w:tcMar>' +
    `<w:vAlign w:val="${header ? "center" : "top"}"/></w:tcPr>` +
    para(runs(text, { bold: header, size }), `${keep ? "<w:keepNext/>" : ""}<w:spacing w:after="0" w:line="252" w:lineRule="auto"/>`) +
    "</w:tc>";
  const row = (cells, header, keep) => {
    if (cells.length !== widths.length) throw new Error(`row has ${cells.length} cells, expected ${widths.length}`);
    return (
      `<w:tr><w:trPr><w:cantSplit/>${header ? "<w:tblHeader/>" : ""}<w:jc w:val="center"/></w:trPr>` +
      cells.map((c, i) => cell(c, widths[i], header, keep)).join("") +
      "</w:tr>"
    );
  };
  return (
    '<w:tbl><w:tblPr><w:tblW w:w="0" w:type="auto"/><w:jc w:val="center"/><w:tblBorders>' +
    ["top", "left", "bottom", "right", "insideH", "insideV"].map(border).join("") +
    '</w:tblBorders><w:tblLayout w:type="fixed"/>' +
    '<w:tblLook w:val="04A0" w:firstRow="1" w:lastRow="0" w:firstColumn="1" w:lastColumn="0" w:noHBand="0" w:noVBand="1"/></w:tblPr>' +
    `<w:tblGrid>${widths.map((w) => `<w:gridCol w:w="${w}"/>`).join("")}</w:tblGrid>` +
    row(head, true, true) +
    rows.map((r, i) => row(r, false, keepTogether && i < rows.length - 1)).join("") +
    "</w:tbl>"
  );
}

// Images ---------------------------------------------------------------
const media = []; // { name, data, rId }

function pngSize(buf) {
  if (buf.toString("ascii", 1, 4) !== "PNG") throw new Error("not a PNG file");
  return { w: buf.readUInt32BE(16), h: buf.readUInt32BE(20) };
}

function figureXml(file, widthIn, maxHeight = 4.0) {
  const abs = path.resolve(REPORT_DIR, file);
  const data = fs.readFileSync(abs);
  const { w, h } = pngSize(data);
  let width = widthIn;
  let height = (widthIn * h) / w;
  if (height > maxHeight) {
    width = (maxHeight * w) / h;
    height = maxHeight;
  }
  const cx = Math.round(width * EMU_PER_INCH);
  const cy = Math.round(height * EMU_PER_INCH);
  const n = media.length + 1;
  const rId = `rIdImg${n}`;
  media.push({ name: `image${n}.png`, data, rId });
  const drawing =
    `<w:drawing><wp:inline distT="0" distB="0" distL="0" distR="0"><wp:extent cx="${cx}" cy="${cy}"/>` +
    `<wp:docPr id="${100 + n}" name="Picture ${n}" descr="${esc(path.basename(file))}"/>` +
    '<wp:cNvGraphicFramePr><a:graphicFrameLocks xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" noChangeAspect="1"/></wp:cNvGraphicFramePr>' +
    '<a:graphic xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main"><a:graphicData uri="http://schemas.openxmlformats.org/drawingml/2006/picture">' +
    '<pic:pic xmlns:pic="http://schemas.openxmlformats.org/drawingml/2006/picture">' +
    `<pic:nvPicPr><pic:cNvPr id="${100 + n}" name="${media[n - 1].name}"/><pic:cNvPicPr/></pic:nvPicPr>` +
    `<pic:blipFill><a:blip r:embed="${rId}"/><a:stretch><a:fillRect/></a:stretch></pic:blipFill>` +
    `<pic:spPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="${cx}" cy="${cy}"/></a:xfrm><a:prstGeom prst="rect"><a:avLst/></a:prstGeom>` +
    '<a:ln w="6350"><a:solidFill><a:srgbClr val="D9D9D9"/></a:solidFill></a:ln></pic:spPr>' +
    "</pic:pic></a:graphicData></a:graphic></wp:inline></w:drawing>";
  return para(`<w:r>${drawing}</w:r>`, '<w:keepNext/><w:spacing w:before="120" w:after="80"/><w:jc w:val="center"/>');
}

// Body elements ---------------------------------------------------------
let words = 0;
const countWords = (text) => String(text).replace(/[`*]/g, "").split(/\s+/).filter(Boolean).length;

function render(el, counted) {
  const add = (text) => {
    if (counted) words += countWords(text);
  };
  switch (el.t) {
    case "p":
      add(el.text);
      return para(runs(el.text));
    case "label":
      add(`${el.name} ${el.text}`);
      return para(runs(`${el.name}  `, { bold: true }) + runs(el.text));
    case "h1":
      return styled("Heading1", el.text, el.numbered ? `<w:numPr><w:ilvl w:val="0"/><w:numId w:val="1"/></w:numPr>` : "");
    case "h2":
      add(el.text);
      return styled("Heading2", el.text);
    case "bul":
      add(el.text);
      return para(runs(el.text), `<w:numPr><w:ilvl w:val="0"/><w:numId w:val="${BULLET_NUM_ID}"/></w:numPr><w:contextualSpacing/>`);
    case "fig":
      return figureXml(el.file, el.widthIn, el.maxHeightIn) + styled("Caption", el.caption.replace(/`/g, ""), '<w:jc w:val="center"/>');
    case "table":
      return (el.caption ? styled("Caption", el.caption, "<w:keepNext/>") : "") + tableXml(el.widths, el.head, el.rows) + empty();
    case "code":
      return el.lines
        .map((line) =>
          para(
            `<w:r><w:rPr><w:rFonts w:ascii="Consolas" w:hAnsi="Consolas" w:cs="Consolas"/><w:sz w:val="19"/><w:szCs w:val="19"/></w:rPr><w:t xml:space="preserve">${esc(line)}</w:t></w:r>`,
            '<w:shd w:val="clear" w:color="auto" w:fill="F7F7F7"/><w:spacing w:after="0" w:line="252" w:lineRule="auto"/><w:ind w:left="240"/>'
          )
        )
        .join("") + empty();
    case "spacer":
      return empty();
    case "pb":
      return pageBreak();
    default:
      throw new Error(`unknown element type ${el.t}`);
  }
}

function coverXml(c) {
  const centred = (text) => para(runs(text), '<w:jc w:val="center"/>');
  const field = ([name, value]) => para(runs(`${name}  `, { bold: true }) + runs(value));
  const split = [6336, 3456];
  const t = tableXml(
    [split[0], split[1]],
    ["Student name", "Student ID"],
    c.students,
    22
  );
  return [
    centred(c.university),
    centred(c.department),
    empty(),
    styled("Title", c.title, '<w:jc w:val="center"/>'),
    styled("Subtitle", c.subtitle1, '<w:jc w:val="center"/>'),
    styled("Subtitle", c.subtitle2, '<w:jc w:val="center"/>'),
    empty(),
    ...c.fields.map(field),
    empty(),
    t,
    empty(),
    pageBreak(),
  ].join("");
}

function tocXml() {
  const fld = (type) => `<w:r><w:fldChar w:fldCharType="${type}"/></w:r>`;
  return (
    styled("FrontHeading", "Table of Contents") +
    para(
      fld("begin") +
        '<w:r><w:instrText xml:space="preserve"> TOC \\o "1-1" \\h \\z \\u </w:instrText></w:r>' +
        fld("separate") +
        "<w:r><w:t>Right click and choose Update Field to build the table of contents.</w:t></w:r>" +
        fld("end"),
      '<w:pStyle w:val="TOC1"/><w:tabs><w:tab w:val="right" w:leader="dot" w:pos="9782"/></w:tabs>'
    ) +
    pageBreak()
  );
}

async function main() {
  const zip = await JSZip.loadAsync(fs.readFileSync(TEMPLATE));
  const doc = await zip.file("word/document.xml").async("string");
  const bodyStart = doc.indexOf("<w:body>") + "<w:body>".length;
  const sectStart = doc.lastIndexOf("<w:sectPr");
  const bodyEnd = doc.indexOf("</w:body>");
  if (bodyStart < 8 || sectStart < 0 || bodyEnd < 0) throw new Error("unexpected template structure");
  const sectPr = doc.slice(sectStart, bodyEnd);

  const body = [
    coverXml(content.cover),
    styled("FrontHeading", "Executive Summary"),
    ...content.summary.map((el) => render(el, true)),
    pageBreak(),
    tocXml(),
    ...content.mainBody.map((el) => render(el, true)),
    ...content.back.map((el) => render(el, false)),
  ].join("");

  zip.file("word/document.xml", doc.slice(0, bodyStart) + body + sectPr + doc.slice(bodyEnd));

  // Bullet list definition (the template's "List Bullet" style shares the heading numbering).
  let numbering = await zip.file("word/numbering.xml").async("string");
  const abstractNum =
    `<w:abstractNum w:abstractNumId="${BULLET_NUM_ID}"><w:multiLevelType w:val="hybridMultilevel"/>` +
    '<w:lvl w:ilvl="0"><w:start w:val="1"/><w:numFmt w:val="bullet"/><w:lvlText w:val="&#8226;"/><w:lvlJc w:val="left"/>' +
    '<w:pPr><w:ind w:left="720" w:hanging="360"/></w:pPr></w:lvl></w:abstractNum>';
  const num = `<w:num w:numId="${BULLET_NUM_ID}"><w:abstractNumId w:val="${BULLET_NUM_ID}"/></w:num>`;
  const firstNum = numbering.indexOf("<w:num ");
  numbering = numbering.slice(0, firstNum) + abstractNum + numbering.slice(firstNum);
  numbering = numbering.replace("</w:numbering>", `${num}</w:numbering>`);
  zip.file("word/numbering.xml", numbering);

  // Images: parts, relationships, content type.
  let rels = await zip.file("word/_rels/document.xml.rels").async("string");
  const relXml = media
    .map((m) => `<Relationship Id="${m.rId}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/image" Target="media/${m.name}"/>`)
    .join("");
  rels = rels.replace("</Relationships>", `${relXml}</Relationships>`);
  zip.file("word/_rels/document.xml.rels", rels);
  for (const m of media) zip.file(`word/media/${m.name}`, m.data);
  let types = await zip.file("[Content_Types].xml").async("string");
  if (!types.includes('Extension="png"')) {
    types = types.replace("<Default ", '<Default Extension="png" ContentType="image/png"/><Default ');
    zip.file("[Content_Types].xml", types);
  }

  // Document properties.
  let core = await zip.file("docProps/core.xml").async("string");
  core = core.replace(/<dc:title>[^<]*<\/dc:title>|<dc:title\/>/, "<dc:title>Big Data Project Report: Financial Consumer Complaints Analytics Platform (Group 11)</dc:title>");
  core = core
    .replace(/<dc:creator>[^<]*<\/dc:creator>/, "<dc:creator>Group 11, 020IABDM2 Big Data Frameworks, USJ</dc:creator>")
    .replace(/<cp:lastModifiedBy>[^<]*<\/cp:lastModifiedBy>/, "<cp:lastModifiedBy>Group 11</cp:lastModifiedBy>")
    .replace(/<dc:description>[^<]*<\/dc:description>/, "<dc:description></dc:description>")
    .replace(/<cp:keywords>[^<]*<\/cp:keywords>/, "<cp:keywords>Big Data, CFPB, consumer complaints, Spark, MongoDB</cp:keywords>");
  zip.file("docProps/core.xml", core);

  fs.mkdirSync(path.dirname(OUTPUT), { recursive: true });
  fs.writeFileSync(OUTPUT, await zip.generateAsync({ type: "nodebuffer", compression: "DEFLATE" }));
  console.log(`written ${OUTPUT} (${content.withStudentIds ? "with student IDs: do not commit" : "student IDs in brackets"})`);
  console.log(`figures: ${media.length}; words from the executive summary to section 8, tables and captions excluded: ${words}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
