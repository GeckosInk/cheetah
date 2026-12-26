// pair_build.go
//
// Costruzione del trie dei pair da chiavi già ordinate: ogni nodo e ogni jump si
// scrive una volta sola, alla sua misura finale. Inserire le stesse chiavi una
// alla volta darebbe le stesse risposte, ma lascerebbe dietro gli slot da cui i
// nodi sono cresciuti e i jump spezzati lungo la strada.
//
// Il trie che ne esce è il più regolare possibile: i nodi stanno solo dove due
// chiavi si separano, sempre a un multiplo dello stride, e in mezzo ci sono jump.
// Un ramo da un byte in un database a stride 2 c'è solo dove una chiave finisce.
package main

import (
	"bytes"
	"errors"
	"fmt"
)

var errPairKeysNotSorted = errors.New("pair_keys_not_sorted")

// openPairNode è un nodo sul percorso dell'ultima chiave: può ancora ricevere
// rami. depth è quanti byte di chiave lo precedono.
type openPairNode struct {
	depth int
	// Con stride 2 i rami da un byte hanno gli indici bassi, ma in ordine di
	// chiave si alternano agli altri: si raccolgono a parte.
	short, wide []byte
}

// pairTrieBuilder riempie un database il cui trie è vuoto e che nessun altro sta
// usando. Va chiuso con finish.
type pairTrieBuilder struct {
	db       *Database
	stride   int
	span     int
	keyWidth int
	capacity int // record oltre i quali un nodo non sta in uno slot condiviso

	open   []openPairNode
	key    []byte // ultima chiave ricevuta, non ancora scritta
	absKey uint64
	hidden bool
	count  uint64
}

func newPairTrieBuilder(db *Database) *pairTrieBuilder {
	span := db.branchCodec.branchCount
	keyWidth := branchKeyWidth(span)
	b := &pairTrieBuilder{
		db:       db,
		stride:   db.branchCodec.chunkBytes,
		span:     span,
		keyWidth: keyWidth,
		open:     []openPairNode{{}},
	}
	if db.pairNodes.Load().pack != nil {
		b.capacity = pairListCapacity(span, keyWidth, db.pairListMaxBytes, db.pairListMaxFillPct, true)
	}
	return b
}

// add accoda una chiave, che deve seguire strettamente la precedente. I byte
// vengono copiati.
func (b *pairTrieBuilder) add(key []byte, absKey uint64, hidden bool) error {
	if len(key) == 0 || absKey > 1<<absoluteKeyBits-1 {
		return fmt.Errorf("invalid_pair_entry:%x", key)
	}
	if b.count > 0 {
		if bytes.Compare(b.key, key) >= 0 {
			return fmt.Errorf("%w:%x", errPairKeysNotSorted, key)
		}
		if err := b.settle(b.splitDepth(key)); err != nil {
			return err
		}
	}
	b.key = append(b.key[:0], key...)
	b.absKey, b.hidden = absKey, hidden
	b.count++
	return nil
}

// finish scrive ciò che resta, radice compresa.
func (b *pairTrieBuilder) finish() error {
	if b.count == 0 {
		return nil
	}
	if err := b.settle(0); err != nil {
		return err
	}
	return b.writeNode(0, &b.open[0])
}

// splitDepth è la profondità del nodo in cui l'ultima chiave e la successiva
// prendono strade diverse.
func (b *pairTrieBuilder) splitDepth(next []byte) int {
	common := 0
	for common < len(b.key) && b.key[common] == next[common] {
		common++
	}
	if common == len(b.key) && common%b.stride == 0 {
		// La prima finisce proprio dove la seconda continua: condividono
		// l'ultimo ramo, che sarà terminale e padre insieme.
		return common - b.stride
	}
	return common - common%b.stride
}

// settle scrive l'ultima chiave e chiude i nodi più profondi di depth, dove non
// può più arrivare niente. All'uscita il nodo in cima è a depth.
func (b *pairTrieBuilder) settle(depth int) error {
	b.reach(depth)
	top := &b.open[len(b.open)-1]
	chunk, rest := b.cut(top.depth)
	if len(rest) == 0 {
		var entry [PairEntrySize]byte
		setEntryTerminal(entry[:], b.absKey, b.hidden)
		if err := b.put(top, chunk, entry[:]); err != nil {
			return err
		}
	} else if err := b.putJump(top, chunk, &JumpNode{Bytes: rest, HasTerminal: true, HiddenTerminal: b.hidden, TerminalKey: b.absKey}); err != nil {
		return err
	}
	for b.open[len(b.open)-1].depth > depth {
		child := b.open[len(b.open)-1]
		b.open = b.open[:len(b.open)-1]
		id, err := b.db.getNewPairTableID()
		if err != nil {
			return err
		}
		if err := b.writeNode(id, &child); err != nil {
			return err
		}
		b.reach(depth)
		parent := &b.open[len(b.open)-1]
		chunk, _ := b.cut(parent.depth)
		if gap := b.key[parent.depth+len(chunk) : child.depth]; len(gap) > 0 {
			err = b.putJump(parent, chunk, &JumpNode{Bytes: gap, NextTableID: id})
		} else {
			var entry [PairEntrySize]byte
			setEntryChild(entry[:], id)
			err = b.put(parent, chunk, entry[:])
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// reach apre un nodo a depth se il percorso non ci arriva ancora.
func (b *pairTrieBuilder) reach(depth int) {
	if b.open[len(b.open)-1].depth < depth {
		b.open = append(b.open, openPairNode{depth: depth})
	}
}

// cut divide l'ultima chiave nel ramo di un nodo e in ciò che segue.
func (b *pairTrieBuilder) cut(depth int) (chunk, rest []byte) {
	end := min(depth+b.stride, len(b.key))
	return b.key[depth:end], b.key[end:]
}

func (b *pairTrieBuilder) putJump(node *openPairNode, chunk []byte, jump *JumpNode) error {
	id, err := b.db.createJump(jump.Bytes, jump.HasTerminal, jump.TerminalKey, jump.HiddenTerminal, jump.NextTableID)
	if err != nil {
		return err
	}
	var entry [PairEntrySize]byte
	setEntryJump(entry[:], id)
	return b.put(node, chunk, entry[:])
}

// put aggiunge un ramo. Se è lo stesso dell'ultimo, quello era una chiave che
// finisce qui e questo è il seguito delle chiavi più lunghe: una entry sola.
func (b *pairTrieBuilder) put(node *openPairNode, chunk, entry []byte) error {
	index, err := b.db.branchCodec.branchIndexFromChunk(chunk)
	if err != nil {
		return err
	}
	var record [4 + PairEntrySize]byte
	putBranchKeyBytes(record[:], b.keyWidth, index)
	size := b.keyWidth + PairEntrySize
	copy(record[b.keyWidth:size], entry)

	body := &node.wide
	if len(chunk) < b.stride {
		body = &node.short
	}
	if at := len(*body) - size; at >= 0 && bytes.Equal((*body)[at:at+b.keyWidth], record[:b.keyWidth]) {
		last := (*body)[at+b.keyWidth:]
		last[0] |= entry[0]
		copy(last[pairEntryChildOffset:], entry[pairEntryChildOffset:])
		return nil
	}
	*body = append(*body, record[:size]...)
	return nil
}

func (b *pairTrieBuilder) writeNode(id uint32, node *openPairNode) error {
	body := append(node.short, node.wide...)
	size := b.keyWidth + PairEntrySize
	if len(body)/size <= b.capacity {
		_, _, err := b.db.pairNodes.Load().pack.store(id, pairPackClassPrimary, 0, b.keyWidth, body)
		return err
	}
	table, err := b.db.getPairTable(id)
	if err != nil {
		return err
	}
	return table.fill(body)
}
