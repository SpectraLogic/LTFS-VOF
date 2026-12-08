// used to do a quick test on code by useing realpacks
package tapehardware

import (
	"fmt"
	. "ltfs-vof/utils"
	"os"
	"slices"
)

type TapeLibrarySimulator struct {
	drives        []TapeDrive
	tapes         []TapeCartridge
	logger        *Logger
	tapeDirectory string
}
type TapeDriveSimulator struct {
	name          string
	tape          *TapeCartridgeSimulator
	number        int
	busy          bool
	tapeDirectory string
	logger        *Logger
}
type TapeCartridgeSimulator struct {
	name string
	slot int
}

func NewTapeLibrarySimulator(tapeDirectory string, numDrives int, logger *Logger) *TapeLibrarySimulator {

	var simulator TapeLibrarySimulator
	simulator.tapeDirectory = tapeDirectory
	simulator.logger = logger

	// create drives based on number of drives
	for i := 0; i < numDrives; i++ {
		simulator.drives = append(simulator.drives, NewTapeDriveSimulator(i, tapeDirectory, logger))
	}
	// find the number of simulated tapes by opening up the sumlator directory
	dirs, err := os.ReadDir(tapeDirectory)
	if err != nil {
		simulator.logger.Fatal(err)
	}
	var tapes []string
	for _, dir := range dirs {
		if !dir.IsDir() {
			continue
		}
		tapes = append(tapes, dir.Name())
	}
	for slot, tape := range tapes {
		simulator.tapes = append(simulator.tapes, NewTapeCartridgeSimulator(slot, tape))
		slot++
	}
	return &simulator
}

// FUNCTIONS THAT IMPLEMENT THE TAPE LIBRARY INTERFACE
// returns copies so callers that filter the lists (e.g. slices.DeleteFunc) cannot change the library's own lists
func (t *TapeLibrarySimulator) Audit() ([]TapeDrive, []TapeCartridge) {
	return slices.Clone(t.drives), slices.Clone(t.tapes)
}
func (t *TapeLibrarySimulator) Load(tape TapeCartridge, drive TapeDrive) error {
	td := drive.(*TapeDriveSimulator)
	if td.busy {
		return fmt.Errorf("simulated drive %s is busy", td.name)
	}
	td.tape = tape.(*TapeCartridgeSimulator)
	td.busy = true
	t.logger.Event("Simulated load: cartridge ", td.tape.Name(), " into ", td.name)
	return nil
}
func (t *TapeLibrarySimulator) Unload(drive TapeDrive) error {
	td := drive.(*TapeDriveSimulator)
	if !td.busy {
		return fmt.Errorf("unload requested for simulated drive %s but it has no cartridge", td.name)
	}
	td.busy = false
	t.logger.Event("Simulated unload: ", td.name)
	return nil
}
func NewTapeDriveSimulator(i int, tapeDirectory string, logger *Logger) *TapeDriveSimulator {
	drive := TapeDriveSimulator{
		name:          fmt.Sprintf("Drive-%d", i),
		busy:          false,
		tapeDirectory: tapeDirectory,
		logger:        logger,
	}
	return &drive
}
func (td *TapeDriveSimulator) SerialNumber() (string, error) {
	return td.name, nil
}
func (td *TapeDriveSimulator) GetCart() (TapeCartridge, bool) {
	if !td.busy {
		return nil, false
	}
	return td.tape, true
}

func (td *TapeDriveSimulator) MountLTFS() (map[string]string, map[string]string, error) {
	if !td.busy {
		return nil, nil, fmt.Errorf("mount requested on simulated drive %s with no cartridge", td.name)
	}
	// tape directory is current directory + tape
	tapeDirectory := td.tapeDirectory + td.tape.Name()
	versionFiles, blockFiles, err := FindVersionAndBlockFiles(tapeDirectory)
	if err != nil {
		return nil, nil, fmt.Errorf("unable to scan simulated tape %s: %w", tapeDirectory, err)
	}
	td.logger.Event("Found ", len(versionFiles), " version files and ", len(blockFiles), " block files on simulated tape ", tapeDirectory)
	return versionFiles, blockFiles, nil
}
func (td *TapeDriveSimulator) Unmount() error {
	return nil
}
func NewTapeCartridgeSimulator(i int, name string) *TapeCartridgeSimulator {
	var cart TapeCartridgeSimulator
	cart.slot = i
	cart.name = name
	return &cart
}
func (c *TapeCartridgeSimulator) GetSlot() int {
	return c.slot
}
func (c *TapeCartridgeSimulator) Name() string {
	return c.name
}
