# Foundry 模型部署交互工具

在已有 Azure AI Foundry（`AIServices`）资源中选择模型、版本、SKU 和容量，并创建部署。脚本不创建 Foundry 资源；实际创建部署可能产生费用。

## 使用

需要 Bash、Azure CLI、`jq`，以及目标订阅和资源的读取、创建部署权限。先运行 `az login`，然后：

```bash
bash foundry-deploy.sh
```

选择订阅后，工具列出该订阅中可访问的 Foundry 资源；只有一个候选时自动选中。模型、版本、格式和 SKU 来自资源的模型目录；容量受 SKU 允许值及订阅配额约束。创建前会显示选项并要求输入 `yes` 确认，输入 `no` 不创建。OpenAI 格式会列出该资源的内容筛选策略，并在创建请求中直接关联所选策略；其他格式不提供此选项。Anthropic 部署需要 Azure CLI 2.93.0 或更新版本，并要求提供机构法定名称、国家/地区代码和行业。

输入容量前，工具在“本次可选容量最大值”的括号中显示每 1 单位额度对应的预计 TPM/RPM，不展示最大值的计算过程。标为每千 TPM 的配额按 1 单位约 1000 TPM 显示；只有模型/SKU 目录的 `rateLimits` 能唯一识别请求限流时才换算 RPM，若目录以 10 秒为窗口，会同时提示短时限制。标为每分钟请求数的配额（如 `gpt-image-2.6-flare`）按 1 单位约 1 RPM 显示，不推测 TPM。没有可靠映射的指标不会显示；两者均无法映射时只显示容量最大值，不附括号。不影响原有容量选择。以上是配置额度的换算，实际推理限流可能受服务端动态策略影响，以部署响应和服务返回为准。

部署名称留空时默认使用**模型名**；部分模型名含 Azure 禁用的资源名称保留词（如 `Microsoft-Decision-1`），此时请明确填写不含保留词的部署名称（如 `decision-1-prod`），模型名本身保持不变。选择 Global/DataZone SKU 前请核对数据处理范围和合规要求。

## 模拟测试

```bash
bash -n foundry-deploy.sh test-foundry-deploy.sh
bash test-foundry-deploy.sh
```

测试用模拟的 `az` 命令，不会创建真实 Azure 部署；它不能代替对实际权限、配额和部署状态的验证。
