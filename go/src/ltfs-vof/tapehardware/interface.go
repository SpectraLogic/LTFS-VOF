// interface each tape library combination needs to adhere to
package tapehardware

type TapeLibrary interface {
	Audit() ([]TapeDrive, []TapeCartridge)
	Load(TapeCartridge, TapeDrive) error
	Unload(TapeDrive) error
}
type TapeDrive interface {
	MountLTFS() (map[string]string, map[string]string, error)
	Unmount() error
	GetCart() (TapeCartridge, bool)
	SerialNumber() (string, error)
}
type TapeCartridge interface {
	Name() string
	GetSlot() int
}
