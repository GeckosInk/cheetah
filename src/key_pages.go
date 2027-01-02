// key_pages.go
package main

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
)

// mainKeyPageCache tiene in memoria le righe di main_keys a pagine di righe
// vicine. Chi scrive un arco, un nodo o un record prende chiavi consecutive, e
// chi lo legge le richiede insieme: una sola pread porta in memoria la riga
// chiesta e le altre che serviranno subito dopo. La cache precedente teneva
// righe singole, quindi ogni riga fredda costava una syscall: metà della CPU di
// una recall a testo libero.
//
// Resta write-through: la riga va al sistema operativo prima che la pagina
// cambi, e prima che il trie la nomini.
//
// Chi si esclude con chi:
//   - la stripe di MainKeysTable separa chi legge una riga da chi la scrive,
//     quindi i byte di una riga in pagina si leggono senza altri lock;
//   - il mutex della casella separa il riempimento (pread + pubblicazione) da
//     chi ha appena scritto e deve aggiornare la pagina. Senza, una pagina letta
//     prima di una pwrite e pubblicata dopo resterebbe vecchia.
type mainKeyPageCache struct {
	slots []mainKeyPageSlot
	// canGrow dice se c'è memoria per pagine nuove; nil = sempre.
	canGrow func() bool
}

type mainKeyPageSlot struct {
	page atomic.Pointer[mainKeyPage]
	mu   sync.Mutex
	// contender è la pagina che ha chiesto per ultima questa casella già
	// occupata: entra solo alla seconda richiesta di fila, così letture sparse su
	// un database enorme non riscrivono 4 KiB per usarne 9 byte.
	contender uint64
}

type mainKeyPage struct {
	index uint64
	// rows è quante righe della pagina esistono nel file.
	rows atomic.Int32
	data [mainKeyPageRows * MainKeysEntrySize]byte
}

const (
	mainKeyPageRows = 512
	// 2048 pagine × 512 righe ≈ un milione di righe in 9 MiB, allocate quando
	// servono. Una corsia dello sharding ne tiene meno: le corsie sono tante.
	mainKeyPages     = 2048
	mainKeySlotPages = 16
)

func newMainKeyPageCache(pages int, canGrow func() bool) *mainKeyPageCache {
	if pages <= 0 {
		return nil
	}
	return &mainKeyPageCache{slots: make([]mainKeyPageSlot, pages), canGrow: canGrow}
}

func (c *mainKeyPageCache) slotFor(key uint64) (*mainKeyPageSlot, uint64, int) {
	index := key / mainKeyPageRows
	return &c.slots[index%uint64(len(c.slots))], index, int(key % mainKeyPageRows)
}

// get copia la riga in entry. Il chiamante tiene la stripe della riga.
func (c *mainKeyPageCache) get(key uint64, entry []byte) bool {
	if c == nil {
		return false
	}
	slot, index, row := c.slotFor(key)
	page := slot.page.Load()
	if page == nil || page.index != index || row >= int(page.rows.Load()) {
		return false
	}
	copy(entry, page.data[row*MainKeysEntrySize:])
	return true
}

// load riempie la pagina della riga e copia la riga in entry. Risponde false
// quando la pagina non è da tenere, o la riga è oltre la fine del file: in quel
// caso decide la lettura singola.
func (c *mainKeyPageCache) load(file io.ReaderAt, key uint64, entry []byte) (bool, error) {
	if c == nil {
		return false, nil
	}
	slot, index, row := c.slotFor(key)
	slot.mu.Lock()
	defer slot.mu.Unlock()
	current := slot.page.Load()
	if current != nil && current.index == index {
		// Un altro lettore l'ha caricata mentre si aspettava.
		if row >= int(current.rows.Load()) {
			return false, nil
		}
		copy(entry, current.data[row*MainKeysEntrySize:])
		return true, nil
	}
	if c.canGrow != nil && !c.canGrow() {
		return false, nil
	}
	if current != nil && slot.contender != index {
		slot.contender = index
		return false, nil
	}
	page := &mainKeyPage{index: index}
	n, err := file.ReadAt(page.data[:], int64(index)*int64(len(page.data)))
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	rows := n / MainKeysEntrySize
	// Una riga a metà in coda al file non è una riga.
	clear(page.data[rows*MainKeysEntrySize:])
	page.rows.Store(int32(rows))
	slot.page.Store(page)
	if row >= rows {
		return false, nil
	}
	copy(entry, page.data[row*MainKeysEntrySize:])
	return true, nil
}

// store aggiorna la pagina, se è in memoria, dopo che la riga è nel file. Il
// chiamante tiene la stripe della riga in scrittura.
func (c *mainKeyPageCache) store(key uint64, entry []byte) {
	if c == nil || len(entry) != MainKeysEntrySize {
		return
	}
	slot, index, row := c.slotFor(key)
	slot.mu.Lock()
	defer slot.mu.Unlock()
	page := slot.page.Load()
	if page == nil || page.index != index {
		return
	}
	copy(page.data[row*MainKeysEntrySize:], entry)
	// Le righe saltate sono zero qui come nel file, oppure le sta scrivendo
	// qualcuno che ne tiene la stripe e passerà da qui.
	if row >= int(page.rows.Load()) {
		page.rows.Store(int32(row + 1))
	}
}

// drop dimentica la pagina di una riga il cui stato su disco è incerto.
func (c *mainKeyPageCache) drop(key uint64) {
	if c == nil {
		return
	}
	slot, index, _ := c.slotFor(key)
	slot.mu.Lock()
	if page := slot.page.Load(); page != nil && page.index == index {
		slot.page.Store(nil)
	}
	slot.mu.Unlock()
}
