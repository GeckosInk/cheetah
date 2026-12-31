// text_unicode.go
//
// Tutto quello che il server sa del testo in Unicode, in un posto solo: come si
// spezza una frase in parole, quando due grafie sono la stessa parola, quali
// nomi sono ammessi e come si accorcia una stringa senza rompere un carattere.
//
// Due livelli distinti, e non vanno confusi:
//
//   - textWords dà la forma *canonica* (NFC, minuscola). "ì" può arrivare come un
//     carattere solo o come "i" seguita dall'accento combinante — è così che macOS
//     scrive i nomi dei file — e senza normalizzare la seconda forma "equìvoco"
//     diventava due parole, "equi" e "voco". È la forma che si salva.
//   - textFold dà la forma *senza accenti*, che serve solo a ritrovare: chi scrive
//     "equivoco" cerca anche "equìvoco". Non sostituisce mai la grafia vera,
//     perché "schon" e "schön" restano due parole diverse.
//
// Le chiavi della trie, i payload e i confronti di GRAPH_QUERY non passano di
// qui: per il motore restano byte opachi.
package main

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// textSpellingWeight è quanto vale una parola ritrovata con altri accenti: quasi
// come quella chiesta, ma a parità di resto la grafia esatta viene prima.
const textSpellingWeight = 0.95

// textMaxSpellings limita quante grafie della stessa parola si seguono.
const textMaxSpellings = 16

// protocolSpaces sono i soli separatori del protocollo. Lo spazio ideografico, il
// NBSP e gli altri spazi Unicode sono contenuto: trattarli da separatori
// troncava in silenzio il valore che li conteneva.
const protocolSpaces = " \t\r\n\v\f"

func protocolTrim(raw string) string {
	return strings.Trim(raw, protocolSpaces)
}

func protocolFields(raw string) []string {
	return strings.FieldsFunc(raw, func(r rune) bool {
		return r < utf8.RuneSelf && strings.IndexByte(protocolSpaces, byte(r)) >= 0
	})
}

func textIsASCII(raw string) bool {
	for i := 0; i < len(raw); i++ {
		if raw[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// textCanonical porta un testo in NFC: due sequenze di code point che si leggono
// uguali diventano gli stessi byte.
func textCanonical(raw string) string {
	if textIsASCII(raw) {
		return raw
	}
	return norm.NFC.String(raw)
}

// textIgnorable dice quali caratteri stanno dentro una parola senza farne parte:
// il trattino morbido dei testi impaginati, i joiner, i selettori di variante.
// Lo spazio a larghezza zero invece separa: è scritto apposta per quello.
func textIgnorable(r rune) bool {
	return (unicode.Is(unicode.Cf, r) && r != '\u200b') ||
		unicode.Is(unicode.Variation_Selector, r) || unicode.Is(unicode.Me, r)
}

// textWords spezza un testo in parole: lettere e cifre di qualunque scrittura,
// in minuscolo, con i segni combinanti che appartengono alla lettera che li
// precede (senza, il devanagari perdeva le vocali e "हिन्दी" diventava tre pezzi).
func textWords(raw string) []string {
	if textIsASCII(raw) {
		return strings.FieldsFunc(strings.ToLower(raw), func(r rune) bool {
			return !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
		})
	}
	var words []string
	var word strings.Builder
	flush := func() {
		if word.Len() > 0 {
			words = append(words, textCanonical(word.String()))
			word.Reset()
		}
	}
	for _, r := range strings.ToLower(norm.NFC.String(raw)) {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			word.WriteRune(r)
		case textIgnorable(r):
		case unicode.IsMark(r) && word.Len() > 0:
			word.WriteRune(r)
		default:
			flush()
		}
	}
	flush()
	return words
}

// textFoldLetters sono le lettere che Unicode non scompone ma che chi non le ha
// sulla tastiera scrive in un altro modo.
var textFoldLetters = map[rune]string{
	'ß': "ss", 'æ': "ae", 'œ': "oe", 'ø': "o", 'ł': "l", 'đ': "d", 'ð': "d",
	'þ': "th", 'ı': "i", 'ħ': "h", 'ŧ': "t", 'ς': "σ",
}

// textFoldDropsMark decide se un segno è un accento, che si può omettere, o parte
// della lettera. Dipende dalla scrittura: il dakuten distingue か da が e la breve
// distingue и da й, quindi fuori dall'elenco i segni restano.
func textFoldDropsMark(base rune, mark rune) bool {
	switch {
	case unicode.In(base, unicode.Latin, unicode.Greek, unicode.Hebrew, unicode.Arabic):
		return true
	case unicode.Is(unicode.Cyrillic, base):
		return mark == '\u0300' || mark == '\u0301' || (mark == '\u0308' && base == 'е')
	}
	return false
}

// textFold riduce una parola già passata da textWords alla grafia di chi non
// scrive accenti. Due parole con la stessa riduzione sono grafie l'una
// dell'altra.
func textFold(word string) string {
	if textIsASCII(word) {
		return word
	}
	var out strings.Builder
	base := rune(0)
	for _, r := range strings.ToLower(norm.NFKD.String(word)) {
		if unicode.IsMark(r) {
			if !textFoldDropsMark(base, r) {
				out.WriteRune(r)
			}
			continue
		}
		base = r
		if spelled, ok := textFoldLetters[r]; ok {
			out.WriteString(spelled)
		} else {
			out.WriteRune(r)
		}
	}
	return norm.NFC.String(out.String())
}

// textClip accorcia a un numero di byte senza lasciare mezzo carattere in coda.
func textClip(raw string, limit int) string {
	if len(raw) <= limit {
		return raw
	}
	for limit > 0 && !utf8.RuneStart(raw[limit]) {
		limit--
	}
	return raw[:limit]
}

// textNameRune dice se un carattere può stare in un nome dichiarato (campo,
// tabella, database, proprietà): lettere e cifre di qualunque scrittura, coi loro
// segni, mai separatori o caratteri di controllo.
func textNameRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.IsMark(r)
}

// textValidName controlla un nome già in forma canonica. Alcuni diventano nomi di
// file: accettare anche la forma scomposta darebbe due nomi diversi su Linux e
// uno solo su macOS.
func textValidName(name string, punctuation string) bool {
	if name == "" || !utf8.ValidString(name) || !norm.NFC.IsNormalString(name) {
		return false
	}
	for i, r := range name {
		if strings.ContainsRune(punctuation, r) {
			continue
		}
		if !textNameRune(r) || (i == 0 && unicode.IsMark(r)) {
			return false
		}
	}
	return true
}
