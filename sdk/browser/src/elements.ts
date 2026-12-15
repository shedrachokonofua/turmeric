import { redactText, redactUrl } from "./redact.ts";
import type { Element as WireElement } from "./wire.gen.ts";

const SENSITIVE_TAGS: Record<string, true> = {
  input: true,
  textarea: true,
  select: true,
};
const SENSITIVE_NAME_ID = /password|card|cvv|ssn|secret|token/i;
const ALLOWED_EXACT_ATTRS: Record<string, true> = {
  ...Object.fromEntries("data-testid data-test data-cy data-slot data-state disabled aria-disabled aria-invalid aria-expanded aria-selected aria-checked aria-busy aria-current aria-controls".split(" ").map(k=>[k,true as const])),
  href: true,
  name: true,
  type: true,
  role: true,
  "aria-label": true,
  "data-turmeric-name": true,
};
const CAPTURE_ATTR_PATTERN = /^data-.*-capture-attribute$/i;

export function isIgnored(target: Element): boolean {
  try {
    let curr: Element | null = target;
    while (curr !== null) {
      if (curr.hasAttribute?.("data-turmeric-ignore")) {
        return true;
      }
      curr = curr.parentElement;
    }
    return false;
  } catch {
    return true;
  }
}

export function isSensitive(target: Element): boolean {
  try {
    let curr: Element | null = target;
    while (curr !== null) {
      if (isElementSensitive(curr)) {
        return true;
      }
      curr = curr.parentElement;
    }
    return false;
  } catch {
    return true;
  }
}

function isElementSensitive(el: Element): boolean {
  try {
    const tag = (el.localName || el.tagName || "").toLowerCase();
    if (SENSITIVE_TAGS[tag]) {
      return true;
    }

    const ce = el.getAttribute("contenteditable");
    if (ce !== null) {
      return true;
    }

    const type = el.getAttribute("type");
    if (type !== null) {
      const lowerType = type.toLowerCase();
      if (lowerType === "password" || lowerType === "hidden") {
        return true;
      }
    }

    const autocomplete = el.getAttribute("autocomplete");
    if (autocomplete !== null && autocomplete.toLowerCase().includes("cc-")) {
      return true;
    }

    const name = el.getAttribute("name");
    if (name !== null && SENSITIVE_NAME_ID.test(name)) {
      return true;
    }

    const id = el.getAttribute("id");
    if (id !== null && SENSITIVE_NAME_ID.test(id)) {
      return true;
    }

    if (el.hasAttribute("data-turmeric-no-capture")) {
      return true;
    }

    return false;
  } catch {
    return true;
  }
}

export function extractDirectText(el: Element): string {
  try {
    let text = "";
    const nodes = el.childNodes;
    for (let i = 0; i < nodes.length; i++) {
      const node = nodes[i];
      if (node && node.nodeType === 3) {
        text += node.nodeValue ?? "";
      }
    }
    return text.trim();
  } catch {
    return "";
  }
}

export function computeIndices(el: Element): { nth_child: number; nth_of_type: number } {
  try {
    const parent = el.parentElement;
    if (!parent) {
      return { nth_child: 1, nth_of_type: 1 };
    }
    let nth_child = 1;
    let nth_of_type = 1;
    const tag = (el.localName || el.tagName || "").toLowerCase();
    for (let s = el.previousElementSibling; s !== null; s = s.previousElementSibling) {
      nth_child++;
      if ((s.localName || s.tagName || "").toLowerCase() === tag) {
        nth_of_type++;
      }
    }
    return { nth_child, nth_of_type };
  } catch {
    return { nth_child: 1, nth_of_type: 1 };
  }
}

export function buildElementChain(target: Element, sensitive: boolean, maskAllText = false): WireElement[] {
  const chain: WireElement[] = [];
  let curr: Element | null = target;

  while (curr !== null) {
    let tag = "";
    try {
      tag = (curr.localName || curr.tagName || "").toLowerCase();
    } catch {
      tag = "";
    }
    if (tag === "html") {
      break;
    }

    const { nth_child, nth_of_type } = computeIndices(curr);
    let classes: string[] = [];
    try {
      classes = Array.from(curr.classList || []).map((c) => redactText(c));
    } catch {
      classes = [];
    }
    let id: string | null = null;
    try {
      id = curr.id ? redactText(curr.id) : null;
    } catch {
      id = null;
    }

    const attributes: Record<string, string> = Object.create(null);
    try {
      const attrs = curr.attributes;
      if (attrs) {
        for (let i = 0; i < attrs.length; i++) {
          const attr = attrs[i];
          if (!attr) continue;
          const name = attr.name.toLowerCase();
          if (name === "value") {
            continue;
          }
          if (name === "href") {
            attributes[attr.name] = redactUrl(attr.value);
          } else if (Object.hasOwn(ALLOWED_EXACT_ATTRS, name) || CAPTURE_ATTR_PATTERN.test(name)) {
            attributes[attr.name] = redactText(attr.value);
          }
        }
      }
    } catch {
      // Ignore attribute reading errors
    }

    let text: string | null = null;
    if (!sensitive && !maskAllText) {
      const direct = extractDirectText(curr);
      if (direct.length > 0) {
        text = redactText(direct).slice(0, 255);
      }
    }

    chain.push({
      tag,
      nth_child,
      nth_of_type,
      id,
      classes,
      attributes,
      text,
    });

    try {
      curr = curr.parentElement;
    } catch {
      curr = null;
    }
  }

  return chain;
}

export function resolveElementName(target: Element, sensitive: boolean, maskAllText = false): string | null {
  try {
    const turmericName = target.getAttribute("data-turmeric-name");
    if (turmericName && turmericName.trim().length > 0) {
      return redactText(turmericName.trim()).slice(0, 255);
    }

    const labelText = findAssociatedLabel(target);
    if (labelText && labelText.trim().length > 0) {
      return redactText(labelText.trim()).slice(0, 255);
    }

    const ariaLabel = target.getAttribute("aria-label");
    if (ariaLabel && ariaLabel.trim().length > 0) {
      return redactText(ariaLabel.trim()).slice(0, 255);
    }

    const placeholder = target.getAttribute("placeholder");
    if (placeholder && placeholder.trim().length > 0) {
      return redactText(placeholder.trim()).slice(0, 255);
    }

    if (!sensitive && !maskAllText) {
      const direct = extractDirectText(target);
      if (direct.length > 0) {
        return redactText(direct).slice(0, 255);
      }
    }

    return null;
  } catch {
    return null;
  }
}

function findAssociatedLabel(target: Element): string | null {
  try {
    const labels = (target as HTMLInputElement).labels;
    if (labels && labels.length > 0) {
      const text = extractDirectOrAllText(labels[0]!, target);
      if (text.length > 0) {
        return text;
      }
    }

    const wrappingLabel = target.closest("label");
    if (wrappingLabel) {
      const text = extractDirectOrAllText(wrappingLabel, target);
      if (text.length > 0) {
        return text;
      }
    }

    const id = target.getAttribute("id");
    if (id && target.ownerDocument) {
      const escapedId = typeof CSS !== "undefined" && CSS.escape ? CSS.escape(id) : id.replace(/["\\]/g, "\\$&");
      const label = target.ownerDocument.querySelector(`label[for="${escapedId}"]`);
      if (label) {
        return extractDirectOrAllText(label, target);
      }
    }

    return null;
  } catch {
    return null;
  }
}

function extractDirectOrAllText(label: Element, target: Element): string {
  if (isSensitive(label) || isIgnored(label)) return "";
  let text = "";
  const nodes = label.childNodes;
  for (let i = 0; i < nodes.length; i++) {
    const node = nodes[i];
    if (node && node.nodeType === 3) {
      text += node.nodeValue ?? "";
    } else if (node && node !== target && node.nodeType === 1 && !isSensitive(node as Element)) {
      text += extractDirectOrAllText(node as Element, target);
    }
  }
  return text.trim();
}
