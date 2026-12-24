#!/usr/bin/env bash
# Interactive deployment of a model available to an existing Foundry account.
set -euo pipefail

die() { printf '错误：%s\n' "$*" >&2; exit 1; }
for tool in az jq; do command -v "$tool" >/dev/null 2>&1 || die "需要安装 $tool"; done

ask() {
  local answer
  while true; do
    printf '%s' "$1"
    read -r answer || die "输入已结束；未创建部署"
    if [[ $answer =~ [^[:space:]] ]]; then
      REPLY=$answer
      return
    fi
    printf '输入不能为空，请重新输入。\n' >&2
  done
}

pick() {
  local label=$1 items=$2 count
  count=$(jq 'length' <<<"$items") || die "无法解析 $label 列表"
  (( count > 0 )) || die "没有可选的 $label"
  if (( count == 1 )); then
    PICKED=$(jq -r '.[0]' <<<"$items")
    printf '%s：%s（自动选中）\n' "$label" "$PICKED"
    return
  fi
  printf '\n%s：\n' "$label"
  jq -r 'to_entries[] | "  \(.key + 1). \(.value)"' <<<"$items"
  while true; do
    ask "选择序号 (1-$count)："
    if [[ $REPLY =~ ^[0-9]{1,15}$ ]] && (( 10#$REPLY >= 1 && 10#$REPLY <= count )); then
      PICKED=$(jq -r --argjson i "$((10#$REPLY - 1))" '.[$i]' <<<"$items")
      return
    fi
    printf '请输入有效序号。\n' >&2
  done
}

subscriptions=$(az account list --output json) || die "无法查询订阅；请先运行 az login"
pick "Azure 订阅" "$(jq -c '[.[] | select(.state == "Enabled") | "\(.name) [\(.id)]"]' <<<"$subscriptions")"
subscription=$(jq -r --arg selected "$PICKED" '.[] | select("\(.name) [\(.id)]" == $selected) | .id' <<<"$subscriptions")
[[ -n $subscription ]] || die "找不到所选订阅"

resources=$(az cognitiveservices account list --subscription "$subscription" -o json) ||
  die "无法查询订阅中的 Foundry 资源；请检查权限"
foundry=$(jq -c '[.[] | select(.kind == "AIServices" and (.name | type == "string")
  and (.resourceGroup | type == "string") and (.location | type == "string"))] | sort_by(.name, .resourceGroup, .location)' <<<"$resources") ||
  die "资源列表响应格式异常"
options=$(jq -c '[.[] | "\(.name) [\(.resourceGroup) / \(.location)]"]' <<<"$foundry")
pick "Foundry 资源" "$options"
resource=$(jq -c --arg selected "$PICKED" \
  '[.[] | select("\(.name) [\(.resourceGroup) / \(.location)]" == $selected)] | if length == 1 then .[0] else error("资源不唯一") end' \
  <<<"$foundry") || die "无法唯一确定所选资源"
account=$(jq -r '.name' <<<"$resource")
rg=$(jq -r '.resourceGroup' <<<"$resource")
resource_id=$(jq -er '.id | select(type == "string" and length > 0)' <<<"$resource") ||
  die "资源未返回 ARM ID"
location=$(jq -er '.location | select(type == "string" and length > 0)' <<<"$resource") ||
  die "资源未返回区域"
printf '资源组：%s；区域：%s\n' "$rg" "$location"

models=$(az cognitiveservices account list-models -g "$rg" -n "$account" --subscription "$subscription" -o json) ||
  die "无法读取目标资源的可用模型"
model_names=$(jq -c '[.[] | select(.name != null and (.skus | type == "array") and (.skus | length > 0)) | .name] | unique' <<<"$models") ||
  die "模型响应格式异常"
pick "可部署模型" "$model_names"
model=$PICKED
versions=$(jq -c --arg name "$model" '[.[] | select(.name == $name and (.version | type == "string") and (.version | length > 0) and (.skus | type == "array") and (.skus | length > 0)) | .version] | unique' <<<"$models") ||
  die "模型版本响应格式异常"
pick "模型版本" "$versions"
version=$PICKED
variants=$(jq -c --arg name "$model" --arg version "$version" \
  '[.[] | select(.name == $name and .version == $version and (.format | type == "string") and (.skus | type == "array")) | .format] | unique' <<<"$models") ||
  die "模型格式响应格式异常"
pick "模型格式（来自资源的模型目录）" "$variants"
format=$PICKED
selected=$(jq -c --arg name "$model" --arg version "$version" --arg format "$format" \
  '[.[] | select(.name == $name and .version == $version and .format == $format)][0]' <<<"$models") ||
  die "无法解析选定模型"
skus=$(jq -c '[.skus[] | select((.name | type == "string") and (.usageName | type == "string") and (.usageName | length > 0)) | .name] | unique' <<<"$selected") ||
  die "SKU 响应格式异常"
pick "可部署 SKU" "$skus"
sku=$PICKED
sku_data=$(jq -c --arg sku "$sku" '[.skus[] | select(.name == $sku)][0]' <<<"$selected")
usage_name=$(jq -er '.usageName | select(type == "string" and length > 0)' <<<"$sku_data") ||
  die "SKU 缺少配额名称，不能安全计算容量"
model_source=$(jq -r '.source // empty' <<<"$selected")

usages=$(az cognitiveservices usage list -l "$location" --subscription "$subscription" -o json) ||
  die "无法查询 $location 区域配额"
quota=$(jq -c --arg name "$usage_name" '[.[] | select(.name.value == $name)]' <<<"$usages") ||
  die "配额响应格式异常"
[[ $(jq 'length' <<<"$quota") == 1 ]] || die "未找到唯一配额项：$usage_name；不允许猜测可用配额"
quota=$(jq -c '.[0]' <<<"$quota")

# Capacity and subscription usage share the SKU's usageName; do not infer a quota from model names.
max=$(jq -er --argjson sku "$sku_data" '
  . as $usage |
  ($usage.limit - $usage.currentValue) as $remaining |
  [$remaining, $sku.capacity.maximum] |
  map(select(. != null)) | min |
  select(type == "number" and . == floor and . > 0)
' <<<"$quota") || die "配额已用尽或容量上限无效"
minimum=$(jq -er --argjson sku "$sku_data" '($sku.capacity.minimum // 1) | select(type == "number" and . == floor and . > 0)' <<<"$quota") ||
  die "SKU 最小容量无效"
step=$(jq -er --argjson sku "$sku_data" '($sku.capacity.step // 1) | select(type == "number" and . == floor and . > 0)' <<<"$quota") ||
  die "SKU 容量步长无效"
allowed=$(jq -c '.capacity.allowedValues // []' <<<"$sku_data")
[[ $(jq -r 'type' <<<"$allowed") == array ]] || die "SKU 容量允许值格式无效"
if [[ $(jq 'length' <<<"$allowed") -gt 0 ]]; then
  candidates=$(jq -c --argjson min "$minimum" --argjson max "$max" \
    '[.[] | select(type == "number" and . == floor and . >= $min and . <= $max)] | unique' <<<"$allowed")
  [[ $(jq 'length' <<<"$candidates") -gt 0 ]] || die "没有满足配额及 SKU 限制的容量"
  maximum=$(jq 'max' <<<"$candidates")
else
  (( max >= minimum )) || die "剩余配额低于 SKU 最小容量 $minimum"
  maximum=$((minimum + (max - minimum) / step * step))
fi

printf '\n模型：%s | 版本：%s | 格式：%s | SKU：%s\n' "$model" "$version" "$format" "$sku"
jq -r '"订阅配额（按资源区域查询，可能跨区域共享）：\(.name.value)；已用 \(.currentValue) / 总额 \(.limit)（API 单位：\(.unit // "未提供")）"' <<<"$quota"
if [[ $(jq 'length' <<<"$allowed") -gt 0 ]]; then
  printf 'SKU capacity.allowedValues：%s。\n' "$(jq -c '.' <<<"$allowed")"
fi
printf '本次可选容量最大值：%s（剩余配额与 SKU 上限取最小值，再按 SKU 最小值 %s、步长 %s 和允许值筛选；不是配额总额）\n' \
  "$maximum" "$minimum" "$step"

if [[ $(jq 'length' <<<"$allowed") -gt 0 && $(jq 'length' <<<"$candidates") == 1 ]]; then
  capacity=$(jq -r '.[0]' <<<"$candidates")
  printf '分配容量：%s（自动选中）\n' "$capacity"
elif (( maximum == minimum )); then
  capacity=$minimum
  printf '分配容量：%s（自动选中）\n' "$capacity"
else
  while true; do
    ask "分配容量 ($minimum-$maximum)："
    capacity=$REPLY
    if [[ $capacity =~ ^[0-9]{1,15}$ ]] && (( 10#$capacity >= minimum && 10#$capacity <= maximum )); then
      capacity=$((10#$capacity))
      if [[ $(jq 'length' <<<"$allowed") -gt 0 ]]; then
        jq -e --argjson n "$capacity" 'index($n) != null' <<<"$candidates" >/dev/null && break
      elif (( (capacity - minimum) % step == 0 )); then
        break
      fi
    fi
    printf '容量不符合剩余配额或 SKU 允许值。\n' >&2
  done
fi

rate_summary=$(jq -rn --argjson quota "$quota" --argjson sku "$sku_data" --argjson capacity "$capacity" '
  ($quota.name.localizedValue // "" | ascii_downcase) as $label |
  ($sku.rateLimits // []) as $limits |
  if ($label | contains("requests per minute")) then
    "预计部署请求限制：\($capacity) RPM；TPM：该配额不提供映射。"
  elif ($label | contains("one thousand tokens per minute") or contains("tokens per minute (thousands)")) then
    ([ $limits[] | select(.count == 1000 and .renewalPeriod == 60) ] | length) as $token_limits |
    ([ $limits[] | select((.count | type) == "number" and .count > 0
      and (.renewalPeriod == 10 or .renewalPeriod == 60)
      and (.count != 1000 or .renewalPeriod != 60)) ]) as $request_limits |
    if $token_limits == 1 and ($request_limits | length) == 1 then
      ($request_limits[0]) as $request |
      "预计部署限制：\($capacity * 1000) TPM、\($capacity * $request.count * 60 / $request.renewalPeriod) RPM" +
      (if $request.renewalPeriod == 10 then
        "（目录按每 10 秒 \($capacity * $request.count) 次请求计，不能集中突发）"
       else "" end) + "。"
    else
      "预计部署限制：\($capacity * 1000) TPM；RPM：模型目录未提供可唯一识别的请求速率，无法换算。"
    end
  else
    "无法从配额名称确定容量单位，TPM/RPM 不换算；请核对模型与 SKU 的官方限流信息。"
  end
') || die "无法解析模型限流信息"
printf '%s\n' "$rate_summary"

existing=$(az cognitiveservices account deployment list -g "$rg" -n "$account" --subscription "$subscription" -o json) ||
  die "无法检查现有部署"
while true; do
  printf '部署名称（回车使用模型名称 %s）：' "$model"
  read -r deployment || die "输入已结束；未创建部署"
  [[ $deployment =~ [^[:space:]] ]] || deployment=$model
  if [[ ! $deployment =~ ^[a-zA-Z0-9][a-zA-Z0-9_.-]*$ ]]; then
    printf '部署名称只能以字母或数字开头，且只能包含字母、数字、点、下划线和连字符。\n' >&2
    continue
  fi
  if jq -e --arg name "$deployment" 'any(.[]; (.name | ascii_downcase) == ($name | ascii_downcase))' <<<"$existing" >/dev/null; then
    printf '同名部署已存在，请输入其他部署名称。\n' >&2
  else
    break
  fi
done

if [[ $format == OpenAI ]]; then
  policies=$(az rest --method get --url "$resource_id/raiPolicies?api-version=2025-06-01" \
    --subscription "$subscription" -o json) || die "无法查询此资源的内容筛选策略"
  all_policies='[]'
  while true; do
    [[ $(jq -r 'type' <<<"$policies") == object && $(jq -r '.value | type' <<<"$policies") == array ]] ||
      die "内容筛选策略响应格式异常"
    all_policies=$(jq -cn --argjson previous "$all_policies" --argjson page "$policies" \
      '$previous + $page.value') || die "无法解析内容筛选策略"
    next=$(jq -r '.nextLink // ""' <<<"$policies")
    [[ -n $next ]] || break
    if [[ $next == https://* && -z ${arm_endpoint:-} ]]; then
      arm_endpoint=$(az cloud show --query endpoints.resourceManager -o tsv) ||
        die "无法获取 Azure Resource Manager 地址"
      arm_endpoint=${arm_endpoint%/}
    fi
    [[ $next == "$resource_id/raiPolicies?"* ||
      ( -n ${arm_endpoint:-} && $next == "$arm_endpoint$resource_id/raiPolicies?"* ) ]] ||
      die "Azure 返回的内容筛选策略分页地址不属于目标资源"
    policies=$(az rest --method get --url "$next" --subscription "$subscription" -o json) ||
      die "无法查询下一页内容筛选策略"
  done
  policy_names=$(jq -c '[.[] | select((.name | type == "string") and (.name | length > 0)) | .name] | unique' <<<"$all_policies") ||
    die "内容筛选策略响应格式异常"
  pick "内容筛选策略" "$policy_names"
  policy=$PICKED
else
  printf '当前模型格式 %s 不使用此脚本的 Azure OpenAI 内容筛选策略选择。\n' "$format"
fi

if [[ $format == Anthropic ]]; then
  help=$(az cognitiveservices account deployment create --help) ||
    die "无法确认当前 Azure CLI 是否支持 Anthropic 部署参数"
  if [[ $help != *--organization-name* || $help != *--industry* || $help != *--country* ]]; then
    extension_dir=$(mktemp -d) || die "无法创建扩展隔离目录"
    trap 'rmdir "$extension_dir"' EXIT
    help=$(AZURE_EXTENSION_DIR="$extension_dir" az cognitiveservices account deployment create --help) ||
      die "无法确认 Azure CLI 核心命令是否支持 Anthropic 部署参数"
    [[ $help == *--organization-name* && $help == *--industry* && $help == *--country* ]] ||
      die "Azure CLI 核心命令不支持 Anthropic 部署参数；请升级至 2.93.0 或更高版本"
    printf '检测到扩展覆盖部署命令；仅此部署调用将使用 Azure CLI 核心命令。\n'
  fi
  printf '\nAnthropic 部署需提供实际使用机构信息，用于 Azure Marketplace 的模型服务条款及供应商确认。\n'
  ask "机构法定名称："; organization_name=$REPLY
  while true; do
    ask "机构所在国家/地区代码（ISO 两位字母，如 CN、US）："
    if [[ $REPLY =~ ^[[:alpha:]]{2}$ ]]; then
      country=${REPLY^^}
      break
    fi
    printf '请输入两位国家/地区代码。\n' >&2
  done
  industries='["technology","finance","healthcare","education","retail","manufacturing","government","media","other"]'
  pick "机构行业" "$industries"
  industry=$PICKED
fi

printf '\n将创建 %s/%s/%s，型号 %s，版本 %s，格式 %s，SKU %s，容量 %s。\n' \
  "$rg" "$account" "$deployment" "$model" "$version" "$format" "$sku" "$capacity"
if [[ $format == OpenAI ]]; then
  printf '创建时关联内容筛选策略：%s\n' "$policy"
fi
printf '创建部署可能产生费用；Global/DataZone 类 SKU 可能涉及跨区域数据处理，请确认合规要求。\n'
if [[ $format == Anthropic ]]; then
  printf '确认即同意 Azure Marketplace 中此模型的服务条款，并提交机构名称、国家/地区及行业用于供应商确认。\n'
fi
while true; do
  ask "确认创建？输入 yes 创建，no 取消："
  case $REPLY in
    yes) break ;;
    no) die "已取消；未创建部署" ;;
    *) printf '请输入 yes 或 no。\n' >&2 ;;
  esac
done
if [[ $format == OpenAI ]]; then
  body=$(jq -cn --arg model "$model" --arg format "$format" --arg version "$version" \
    --arg source "$model_source" --arg sku "$sku" --argjson capacity "$capacity" --arg policy "$policy" \
    '{sku:{name:$sku,capacity:$capacity},
      properties:{model:({name:$model,format:$format,version:$version} +
        (if $source == "" then {} else {source:$source} end)),raiPolicyName:$policy}}') ||
    die "无法构造部署请求"
  deployment_url="$resource_id/deployments/$deployment?api-version=2025-06-01"
  az rest --method put --url "$deployment_url" \
    --body "$body" --subscription "$subscription" -o json ||
    die "部署创建失败；请检查权限、实时可用配额和部署状态"
  created=$(az rest --method get --url "$deployment_url" --subscription "$subscription" -o json) ||
    die "创建请求已提交，但无法核对部署与内容筛选策略；请在 Azure 中检查部署状态，勿盲目重试"
  jq -e --arg name "$deployment" --arg policy "$policy" \
    '.name == $name and .properties.raiPolicyName == $policy' <<<"$created" >/dev/null ||
    die "创建请求已提交，但部署的内容筛选策略未核对成功；请在 Azure 中检查部署状态，勿盲目重试"
  printf '已核对部署 %s 关联内容筛选策略 %s；状态：%s\n' \
    "$deployment" "$policy" "$(jq -r '.properties.provisioningState // "未返回"' <<<"$created")"
  exit 0
fi
args=(-g "$rg" -n "$account" --subscription "$subscription"
  --deployment-name "$deployment" --model-name "$model"
  --model-version "$version" --model-format "$format"
  --sku-name "$sku" --sku-capacity "$capacity" -o json)
[[ -z $model_source ]] || args+=(--model-source "$model_source")
if [[ $format == Anthropic ]]; then
  args+=(--organization-name "$organization_name" --industry "$industry" --country "$country")
fi
if [[ -v extension_dir ]]; then
  AZURE_EXTENSION_DIR="$extension_dir" az cognitiveservices account deployment create "${args[@]}" ||
    die "部署创建失败；请检查权限、实时可用配额和部署状态"
else
  az cognitiveservices account deployment create "${args[@]}" ||
    die "部署创建失败；请检查权限、实时可用配额和部署状态"
fi
