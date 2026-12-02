@file:Suppress("ktlint:standard:filename")

package no.nav.sf.pdl.kafka

import com.google.gson.JsonArray
import com.google.gson.JsonNull
import com.google.gson.JsonObject
import com.google.gson.JsonParser
import org.apache.kafka.clients.consumer.ConsumerRecord
import java.io.File

fun isTombstoneOrSalesforceTagged(record: ConsumerRecord<String, String?>): Boolean {
    try {
        if (record.value() == null) return true // Allow tombstone signal
        val obj = JsonParser.parseString(record.value()) as JsonObject
        if (obj["tags"] == null || obj["tags"] is JsonNull) return false
        return (obj["tags"] as JsonArray).any { it.asString == "SALESFORCE" }
    } catch (e: Exception) {
        throw RuntimeException("Unable to parse value for salesforce tag filter ${e.message}")
    }
}

fun hasVergemaalEllerFremtidsfullmakt(record: ConsumerRecord<String, String?>): Boolean {
    try {
        if (record.value() == null) return false // Allow tombstone signal
        val obj = JsonParser.parseString(record.value()) as JsonObject
        if (obj["hentPerson"] == null) return false
        val hentPerson = obj["hentPerson"] as JsonObject
        if (hentPerson["vergemaalEllerFremtidsfullmakt"] == null || hentPerson["vergemaalEllerFremtidsfullmakt"] is JsonNull) return false
        if (hentPerson["vergemaalEllerFremtidsfullmakt"] is JsonArray &&
            (hentPerson["vergemaalEllerFremtidsfullmakt"] as JsonArray).isEmpty
        ) {
            return false
        }
        return true
    } catch (e: Exception) {
        throw RuntimeException("Unable to parse value for hasVergemaalEllerFremtidsfullmakt filter ${e.message}")
    }
}
