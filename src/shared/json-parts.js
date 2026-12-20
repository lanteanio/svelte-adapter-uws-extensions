// Split compact JSON written by JSON.stringify or Redis cjson. Keep both
// names and values as JSON text: even a field name can contain a lone
// surrogate. Skip nested containers iteratively, ignoring delimiters inside
// strings. This locates boundaries in serialized rows, not arbitrary input.
export const JSON_PARTS = String.raw`
local function stringEnd(s, pos)
  while true do
    pos = string.find(s, '["\\]', pos + 1)
    if not pos then return nil end
    if string.byte(s, pos) == 34 then return pos end
    pos = pos + 1
  end
end
local function valueEnd(s, pos)
  local c = string.byte(s, pos)
  if c == 34 then return stringEnd(s, pos) end
  if c ~= 123 and c ~= 91 then
    local last = string.find(s, '[,}%]]', pos)
    if last and last > pos then return last - 1 end
    return nil
  end
  local depth = 1
  repeat
    pos = string.find(s, '["{}%[%]]', pos + 1)
    if not pos then return nil end
    c = string.byte(s, pos)
    if c == 34 then
      pos = stringEnd(s, pos)
      if not pos then return nil end
    elseif c == 123 or c == 91 then depth = depth + 1
    else depth = depth - 1 end
  until depth == 0
  return pos
end
local function jsonParts(s)
  local object = string.byte(s) == 123
  if not object and string.byte(s) ~= 91 then return nil end
  if string.byte(s, -1) ~= (object and 125 or 93) then return nil end
  local parts, pos = {}, 2
  while pos < #s do
    local key
    if object then
      if string.byte(s, pos) ~= 34 then return nil end
      local last = stringEnd(s, pos)
      if not last or string.byte(s, last + 1) ~= 58 then return nil end
      key = string.sub(s, pos, last)
      pos = last + 2
    else key = #parts + 1 end
    local last = valueEnd(s, pos)
    if not last or last >= #s then return nil end
    parts[key] = string.sub(s, pos, last)
    if last == #s - 1 then break end
    if string.byte(s, last + 1) ~= 44 then return nil end
    pos = last + 2
  end
  return parts
end
`;
