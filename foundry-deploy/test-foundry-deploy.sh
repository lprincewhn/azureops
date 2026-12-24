#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'result=$?; if (( result != 0 )); then for file in "$tmp/out" "$tmp/err"; do if [[ -f $file ]]; then cat "$file" >&2; fi; done; fi; rm -rf "$tmp"' EXIT

cat >"$tmp/az" <<'MOCK'
#!/usr/bin/env bash
case "$*" in
  "account list --output json")
    if [[ ${MULTI_SUB:-} == 1 ]]; then
      printf '[{"name":"Test","id":"sub-1","state":"Enabled"},{"name":"Other","id":"sub-2","state":"Enabled"}]\n'
    else
      printf '[{"name":"Test","id":"sub-1","state":"Enabled"}]\n'
    fi ;;
  *"cognitiveservices account list --subscription "*)
    if [[ ${NO_RESOURCE:-} == 1 ]]; then
      printf '[]\n'
    elif [[ ${MULTI_RESOURCE:-} == 1 ]]; then
      printf '[{"id":"/subscriptions/sub-2/resourceGroups/rg/providers/Microsoft.CognitiveServices/accounts/account","name":"account","resourceGroup":"rg","location":"australiaeast","kind":"AIServices"},{"id":"/subscriptions/sub-2/resourceGroups/rg-alt/providers/Microsoft.CognitiveServices/accounts/account-two","name":"account-two","resourceGroup":"rg-alt","location":"eastus2","kind":"AIServices"},{"name":"not-foundry","resourceGroup":"ignored","location":"eastus2","kind":"OpenAI"}]\n'
    else
      printf '[{"id":"/subscriptions/sub-1/resourceGroups/rg/providers/Microsoft.CognitiveServices/accounts/account","name":"account","resourceGroup":"rg","location":"australiaeast","kind":"AIServices"},{"name":"not-foundry","resourceGroup":"ignored","location":"eastus2","kind":"OpenAI"}]\n'
    fi ;;
  "rest --method get "*"/raiPolicies?api-version=2025-06-01&page=2"* )
    printf '{"value":[{"name":"Microsoft.Default"}]}\n' ;;
  "rest --method get "*"/raiPolicies?api-version=2025-06-01"* )
    if [[ ${NO_POLICIES:-} == 1 ]]; then
      printf '{"value":[]}\n'
    elif [[ ${PAGED_POLICIES:-} == 1 ]]; then
      printf '{"value":[{"name":"Custom.Safe"}],"nextLink":"/subscriptions/sub-1/resourceGroups/rg/providers/Microsoft.CognitiveServices/accounts/account/raiPolicies?api-version=2025-06-01&page=2"}\n'
    elif [[ ${MULTI_POLICY:-} == 1 ]]; then
      printf '{"value":[{"name":"Microsoft.Default"},{"name":"Custom.Safe"}]}\n'
    else
      printf '{"value":[{"name":"Microsoft.Default"}]}\n'
    fi ;;
  "rest --method get "*"/deployments/"* )
    if [[ ${WRONG_POLICY:-} == 1 ]]; then
      printf '{"name":"example-deploy","properties":{"raiPolicyName":"Other","provisioningState":"Succeeded"}}\n'
    else
      args=("$@")
      for ((i=0; i<${#args[@]}-1; i++)); do
        if [[ ${args[i]} == --url ]]; then
          deployment_name=${args[i+1]%%\?*}
          deployment_name=${deployment_name##*/}
        fi
      done
      jq -cn --arg name "$deployment_name" \
        --arg policy "$(jq -r '.properties.raiPolicyName' "$MOCK_CREATE_ARGS.body")" \
        '{name:$name,properties:{raiPolicyName:$policy,provisioningState:"Succeeded"}}'
    fi ;;
  "rest --method put "*)
    if [[ ${FAIL_PUT:-} == 1 ]]; then
      printf 'Rejected\n' >&2
      exit 1
    fi
    printf '%s\n' "$*" >"$MOCK_CREATE_ARGS"
    args=("$@")
    for ((i=0; i<${#args[@]}-1; i++)); do
      if [[ ${args[i]} == --body ]]; then
        printf '%s\n' "${args[i+1]}" >"$MOCK_CREATE_ARGS.body"
      fi
    done
    printf '{"name":"example-deploy","properties":{"provisioningState":"Succeeded","raiPolicyName":"Microsoft.Default"}}\n' ;;
  *"account list-models "*)
    extra_model=''
    if [[ ${MULTI_MODEL:-} == 1 ]]; then
      extra_model='{"name":"zzz","version":"2026-01","format":"OpenAI","skus":[{"name":"GlobalStandard","usageName":"example.global"}]}'
    fi
    default_limits='[{"count":1,"renewalPeriod":60},{"count":1000,"renewalPeriod":60}]'
    jq -cn --argjson extra "[$extra_model]" --arg name "${MODEL_NAME:-example}" \
      --arg format "${MODEL_FORMAT:-OpenAI}" --argjson maximum "${SKU_MAX:-12}" \
      --argjson step "${SKU_STEP:-2}" \
      --argjson limits "${RATE_LIMITS:-$default_limits}" \
      '$extra + [{name:$name,version:"2026-01",format:$format,
        skus:[{name:"GlobalStandard",usageName:"example.global",
          rateLimits:$limits,capacity:{minimum:2,maximum:$maximum,step:$step}}]}]' ;;
  *"usage list "*)
    if [[ ${NO_QUOTA:-} == 1 ]]; then
      printf '[]\n'
    else
      jq -cn --arg label "${QUOTA_LABEL:-One Thousand Tokens Per Minute - example}" \
        --argjson used "${QUOTA_USED:-3}" --argjson limit "${QUOTA_LIMIT:-10}" \
        '[{name:{value:"example.global",localizedValue:$label},
          currentValue:$used,limit:$limit,unit:"Count"}]'
    fi ;;
  *"deployment list "*)
    printf '[{"name":"taken"},{"name":"%s"}]\n' "${EXISTING_NAME:-taken}" ;;
  *"deployment create --help")
    if [[ ${OLD_CLI:-} != 1 && ( ${OVERRIDE_CLI:-} != 1 || -n ${AZURE_EXTENSION_DIR:-} ) ]]; then
      printf '%s\n' '--organization-name --industry --country'
    fi ;;
  *"deployment create "*)
    if [[ ${OVERRIDE_CLI:-} == 1 ]]; then
      [[ -n ${AZURE_EXTENSION_DIR:-} ]] || { echo 'Extension override not isolated' >&2; exit 1; }
      printf '%s\n' "$AZURE_EXTENSION_DIR" >"$MOCK_CREATE_ARGS.extension"
    fi
    printf '%s\n' "$*" >"$MOCK_CREATE_ARGS"
    printf '{"name":"example-deploy","properties":{"provisioningState":"Succeeded"}}\n' ;;
  *)
    printf 'Unexpected Azure CLI call: %s\n' "$*" >&2
    exit 1 ;;
esac
MOCK
chmod +x "$tmp/az"
export PATH="$tmp:$PATH" MOCK_CREATE_ARGS="$tmp/create-args"

printf '6\nexample-deploy\nyes\n' |
  bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '本次可选容量最大值：6（每 1 单位额度约为 1000 TPM、1 RPM）' "$tmp/out"
! grep -q '剩余配额与 SKU 上限取最小值\|预计部署限制' "$tmp/out"
max_line=$(grep -n '本次可选容量最大值' "$tmp/out" | head -1)
prompt_line=$(grep -n '分配容量 (2-6)' "$tmp/out" | head -1)
(( ${max_line%%:*} < ${prompt_line%%:*} ))
! grep -q 'maxCapacity\|capacity.maximum\|剩余配额：' "$tmp/out"
grep -q '内容筛选策略：Microsoft.Default（自动选中）' "$tmp/out"
grep -q '已核对部署 example-deploy 关联内容筛选策略 Microsoft.Default' "$tmp/out"
grep -q -- '--method put' "$MOCK_CREATE_ARGS"
grep -q -- 'raiPolicyName' "$MOCK_CREATE_ARGS"
jq -e '.properties.raiPolicyName == "Microsoft.Default" and .properties.model.format == "OpenAI" and .sku.capacity == 6' "$MOCK_CREATE_ARGS.body" >/dev/null ||
  { cat "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body" >&2; exit 1; }
grep -q -- '--subscription sub-1' "$MOCK_CREATE_ARGS"
grep -q -- '/resourceGroups/rg/providers/Microsoft.CognitiveServices/accounts/account/deployments/example-deploy?' "$MOCK_CREATE_ARGS"
grep -q 'Azure 订阅：Test \[sub-1\]（自动选中）' "$tmp/out"
grep -q 'Foundry 资源：account \[rg / australiaeast\]（自动选中）' "$tmp/out"
grep -q '资源组：rg；区域：australiaeast' "$tmp/out"
grep -q '可部署模型：example（自动选中）' "$tmp/out"
grep -q '模型版本：2026-01（自动选中）' "$tmp/out"
grep -q '模型格式（来自资源的模型目录）：OpenAI（自动选中）' "$tmp/out"
grep -q '可部署 SKU：GlobalStandard（自动选中）' "$tmp/out"
! grep -q '选择序号' "$tmp/out"
[[ $(grep -o '分配容量' "$tmp/out" | wc -l) -eq 1 ]]
[[ $(grep -o '分配容量\|部署名称' "$tmp/out" | head -2 | paste -sd ',' -) == '分配容量,部署名称' ]]

rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"
printf '6\nexample-deploy\n2\nyes\n' |
  PAGED_POLICIES=1 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
jq -e '.properties.raiPolicyName == "Microsoft.Default"' "$MOCK_CREATE_ARGS.body" >/dev/null
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"
if printf '6\nexample-deploy\nyes\n' |
  WRONG_POLICY=1 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"; then
  echo 'Unverified policy association was accepted' >&2
  exit 1
fi
grep -q '策略未核对成功' "$tmp/err"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"
printf '6\nexample-deploy\n1\nyes\n' |
  MULTI_POLICY=1 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '内容筛选策略：' "$tmp/out"
jq -e '.properties.raiPolicyName == "Custom.Safe"' "$MOCK_CREATE_ARGS.body" >/dev/null
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"
if printf '6\nexample-deploy\n' |
  NO_POLICIES=1 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"; then
  echo 'Missing content filter policies were not rejected' >&2
  exit 1
fi
grep -q '没有可选的 内容筛选策略' "$tmp/err"
[[ ! -e "$MOCK_CREATE_ARGS" ]]
if printf '6\nexample-deploy\nyes\n' |
  FAIL_PUT=1 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"; then
  echo 'Failed policy deployment was not rejected' >&2
  exit 1
fi
grep -q '部署创建失败' "$tmp/err"
[[ ! -e "$MOCK_CREATE_ARGS" ]]
printf 'example-deploy\nyes\n' |
  QUOTA_USED=8 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '分配容量：2（自动选中）' "$tmp/out"
jq -e '.sku.capacity == 2' "$MOCK_CREATE_ARGS.body" >/dev/null
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

printf '2\nexample-deploy\nyes\n' |
  MODEL_NAME=gpt-image-2.6-flare SKU_STEP=1 QUOTA_LIMIT=4 QUOTA_USED=2 \
    QUOTA_LABEL='Requests Per Minute - GPT 2.6 Flare Image Generation' \
    RATE_LIMITS='[{"count":1,"renewalPeriod":60}]' \
    bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '本次可选容量最大值：2（每 1 单位额度约为 1 RPM）' "$tmp/out"
! grep -q 'TPM 无可用映射' "$tmp/out"
jq -e '.sku.capacity == 2 and .properties.model.name == "gpt-image-2.6-flare"' \
  "$MOCK_CREATE_ARGS.body" >/dev/null
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

printf '6\nexample-deploy\nyes\n' |
  RATE_LIMITS='[{"count":1,"renewalPeriod":10},{"count":1000,"renewalPeriod":60}]' \
    bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '本次可选容量最大值：6（每 1 单位额度约为 1000 TPM、6 RPM；按每 10 秒 1 次请求限制）' "$tmp/out"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

printf '6\nexample-deploy\nyes\n' |
  RATE_LIMITS='[{"count":10,"renewalPeriod":60},{"count":1000,"renewalPeriod":60}]' \
    bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '本次可选容量最大值：6（每 1 单位额度约为 1000 TPM、10 RPM）' "$tmp/out"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

printf '6\nexample-deploy\nyes\n' |
  RATE_LIMITS='null' bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '本次可选容量最大值：6（每 1 单位额度约为 1000 TPM）' "$tmp/out"
! grep -q 'RPM 无法从模型目录可靠换算' "$tmp/out"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

printf '6\nexample-deploy\nyes\n' |
  RATE_LIMITS='[{"count":2,"renewalPeriod":60},{"count":3,"renewalPeriod":60},{"count":1000,"renewalPeriod":60}]' \
    bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '本次可选容量最大值：6（每 1 单位额度约为 1000 TPM）' "$tmp/out"
! grep -q 'RPM 无法从模型目录可靠换算' "$tmp/out"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

printf '6\nexample-deploy\nyes\n' |
  QUOTA_LABEL='Unknown quota units' bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -qx '本次可选容量最大值：6' "$tmp/out"
! grep -q '映射未知' "$tmp/out"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

printf '1\n6\nexample-deploy\nyes\n' |
  MULTI_MODEL=1 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '可部署模型：' "$tmp/out"
grep -q '选择序号 (1-2)' "$tmp/out"
jq -e '.properties.model.name == "example"' "$MOCK_CREATE_ARGS.body" >/dev/null
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

printf '2\n2\n6\nexample-deploy\nyes\n' |
  MULTI_SUB=1 MULTI_RESOURCE=1 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '选择序号 (1-2)' "$tmp/out"
grep -q -- '--subscription sub-2' "$MOCK_CREATE_ARGS"
grep -q -- '/resourceGroups/rg-alt/providers/Microsoft.CognitiveServices/accounts/account-two/deployments/' "$MOCK_CREATE_ARGS"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

if NO_RESOURCE=1 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"; then
  echo 'Empty Foundry subscription was not rejected' >&2
  exit 1
fi
grep -q '没有可选的 Foundry 资源' "$tmp/err"
[[ ! -e "$MOCK_CREATE_ARGS" ]]

printf '6\n\nyes\n' |
  bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q -- '/deployments/example?' "$MOCK_CREATE_ARGS"
grep -q '部署名称（回车使用模型名称 example）' "$tmp/out"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"
printf '6\n\nother\nyes\n' |
  EXISTING_NAME=example bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '同名部署已存在' "$tmp/err"
grep -q -- '/deployments/other?' "$MOCK_CREATE_ARGS"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"
if printf '' |
  NO_QUOTA=1 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"; then
  echo 'Missing quota was not rejected' >&2
  exit 1
fi
grep -q '未找到唯一配额项' "$tmp/err"
[[ ! -e "$MOCK_CREATE_ARGS" ]]

if printf '' |
  QUOTA_USED=10 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"; then
  echo 'Exhausted quota was not rejected' >&2
  exit 1
fi
grep -q '配额已用尽' "$tmp/err"
[[ ! -e "$MOCK_CREATE_ARGS" ]]

printf '5\nexample-deploy\nyes\n' |
  MODEL_MAX=3 SKU_STEP=1 QUOTA_LIMIT=315 QUOTA_USED=0 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
! grep -q 'maxCapacity\|capacity.maximum\|剩余配额：' "$tmp/out"
grep -q '本次可选容量最大值：12' "$tmp/out"
jq -e '.sku.capacity == 5' "$MOCK_CREATE_ARGS.body" >/dev/null
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

printf '3\nexample-deploy\nyes\n' |
  SKU_MAX=3 SKU_STEP=1 QUOTA_LIMIT=315 QUOTA_USED=0 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
! grep -q 'maxCapacity\|capacity.maximum\|剩余配额：' "$tmp/out"
grep -q '本次可选容量最大值：3' "$tmp/out"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

printf 'oops\n3\n1\nabc\n3\n6\ntaken\nexample-deploy\nmaybe\nyes\n' |
  MULTI_RESOURCE=1 bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '请输入有效序号' "$tmp/err"
grep -q '同名部署已存在' "$tmp/err"
grep -q '容量不符合' "$tmp/err"
grep -q '请输入 yes 或 no' "$tmp/err"
grep -q -- '/deployments/example-deploy?' "$MOCK_CREATE_ARGS"
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.body"

if printf '6\nexample-deploy\nno\n' |
  bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"; then
  echo 'Cancellation was not rejected' >&2
  exit 1
fi
[[ ! -e "$MOCK_CREATE_ARGS" ]]

printf '6\n\nContoso Ltd\nUSA\ncn\n1\nyes\n' |
  MODEL_NAME=claude-sonnet-4-6 MODEL_FORMAT=Anthropic bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"
grep -q '两位国家/地区代码' "$tmp/err"
grep -q 'Azure Marketplace' "$tmp/out"
grep -q -- '--model-format Anthropic' "$MOCK_CREATE_ARGS"
grep -q -- '--organization-name Contoso Ltd --industry technology --country CN' "$MOCK_CREATE_ARGS"
grep -q -- '--deployment-name claude-sonnet-4-6' "$MOCK_CREATE_ARGS"
rm "$MOCK_CREATE_ARGS"

printf '6\n\nContoso Ltd\nUS\n1\nyes\n' |
  OVERRIDE_CLI=1 MODEL_NAME=claude-sonnet-4-6 MODEL_FORMAT=Anthropic bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err" ||
  { cat "$tmp/out" "$tmp/err" >&2; exit 1; }
grep -q '扩展覆盖部署命令' "$tmp/out"
grep -q -- '--organization-name Contoso Ltd --industry technology --country US' "$MOCK_CREATE_ARGS"
[[ ! -d $(<"$MOCK_CREATE_ARGS.extension") ]]
rm "$MOCK_CREATE_ARGS" "$MOCK_CREATE_ARGS.extension"

if printf '6\n\n' |
  OLD_CLI=1 MODEL_NAME=claude-sonnet-4-6 MODEL_FORMAT=Anthropic bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"; then
  echo 'Unsupported CLI did not fail before deployment' >&2
  exit 1
fi
grep -q '请升级至 2.93.0' "$tmp/err"
[[ ! -e "$MOCK_CREATE_ARGS" ]]

if printf '6\n\nContoso Ltd\nUS\n1\nno\n' |
  MODEL_NAME=claude-sonnet-4-6 MODEL_FORMAT=Anthropic bash ./foundry-deploy.sh >"$tmp/out" 2>"$tmp/err"; then
  echo 'Anthropic cancellation was not rejected' >&2
  exit 1
fi
[[ ! -e "$MOCK_CREATE_ARGS" ]]
echo 'All mock tests passed'
