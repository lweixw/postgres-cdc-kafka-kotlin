package outbox.worker

import outbox.OutboxConfig

/**
 * Reads the outboxes this worker publishes from environment variables.
 *
 * Single outbox (default): OUTBOX_PREFIX, OUTBOX_PUBLICATION, OUTBOX_SLOT, OUTBOX_ALLOWED_TOPICS.
 *
 * Several outboxes: OUTBOX_NAMES=orders,payments, then per name (upper-cased in the variable):
 *   OUTBOX_<NAME>_PREFIX          default: the name
 *   OUTBOX_<NAME>_SLOT            default: <name>_outbox
 *   OUTBOX_<NAME>_ALLOWED_TOPICS  comma-separated topics or prefixes ending in *
 * All outboxes use OUTBOX_PUBLICATION (logical messages ignore the publication, so one is enough).
 */
fun outboxConfigs(env: Map<String, String>): List<OutboxConfig> {
    val defaults = OutboxConfig()
    val publication = env["OUTBOX_PUBLICATION"] ?: defaults.publication
    val names = env["OUTBOX_NAMES"]?.let(::csv)
    if (names != null) require(names.isNotEmpty()) { "OUTBOX_NAMES is empty" }
    names?.forEach { name ->
        require(NAME.matches(name)) { "invalid outbox name '$name' in OUTBOX_NAMES (use [a-z0-9_])" }
        // e.g. name "create" would read its slot from OUTBOX_CREATE_SLOT
        require(SUFFIXES.none { key(name) + it in WORKER_VARIABLES }) { "outbox name '$name' clashes with a worker variable" }
    }
    // A mistyped or misplaced variable would be silently ignored: a lost allow-list, slot or prefix.
    // Only setting-like names are checked: Kubernetes injects e.g. OUTBOX_SERVICE_HOST for a Service "outbox".
    val known = if (names == null) SINGLE_OUTBOX_VARIABLES
    else MULTI_OUTBOX_VARIABLES + names.flatMap { name -> SUFFIXES.map { key(name) + it } }
    val unknown = env.keys.filter { v ->
        v.startsWith("OUTBOX_") && (SUFFIXES + "PUBLICATION").any { v.endsWith("_$it") } && v !in known
    }.sorted()
    require(unknown.isEmpty()) {
        if (names == null) "unknown variables $unknown (several outboxes need OUTBOX_NAMES)"
        else "unknown variables $unknown (with OUTBOX_NAMES, use OUTBOX_<NAME>_PREFIX/SLOT/ALLOWED_TOPICS for a listed name)"
    }
    if (names == null) {
        return listOf(
            OutboxConfig(
                prefix = env["OUTBOX_PREFIX"] ?: defaults.prefix,
                publication = publication,
                slot = env["OUTBOX_SLOT"] ?: defaults.slot,
                allowedTopics = csv(env["OUTBOX_ALLOWED_TOPICS"]).toSet(),
            )
        )
    }
    require(names.toSet().size == names.size) { "OUTBOX_NAMES has duplicates: $names" }
    val configs = names.map { name ->
        val key = key(name)
        OutboxConfig(
            prefix = env["${key}PREFIX"] ?: name,
            publication = publication,
            slot = env["${key}SLOT"] ?: "${name}_outbox",
            allowedTopics = csv(env["${key}ALLOWED_TOPICS"]).toSet(),
        )
    }
    // Sharing a slot or a prefix silently loses or duplicates events (see docs/multi-outbox.md).
    require(configs.map { it.slot }.toSet().size == configs.size) { "outboxes must not share a slot" }
    require(configs.map { it.prefix }.toSet().size == configs.size) { "outboxes must not share a prefix" }
    return configs
}

private val NAME = Regex("[a-z0-9_]+")
private val SUFFIXES = listOf("PREFIX", "SLOT", "ALLOWED_TOPICS")
private val MULTI_OUTBOX_VARIABLES = setOf("OUTBOX_NAMES", "OUTBOX_PUBLICATION", "OUTBOX_CREATE_SLOT")
private val SINGLE_OUTBOX_VARIABLES = setOf("OUTBOX_PREFIX", "OUTBOX_PUBLICATION", "OUTBOX_SLOT", "OUTBOX_ALLOWED_TOPICS", "OUTBOX_CREATE_SLOT")
private val WORKER_VARIABLES = MULTI_OUTBOX_VARIABLES + SINGLE_OUTBOX_VARIABLES

private fun key(name: String) = "OUTBOX_${name.uppercase()}_"

private fun csv(value: String?): List<String> = value.orEmpty().split(',').map { it.trim() }.filter { it.isNotEmpty() }
