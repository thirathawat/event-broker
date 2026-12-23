package protocol

import "encoding/binary"

// APIVersionsRequest asks which requests the broker supports. The name and version
// of the client software in it are ignored.
type APIVersionsRequest struct{}

func (r *APIVersionsRequest) fields(c *codec, version int16) {
	if !c.encoding {
		c.b = nil
		return
	}
	if version >= flexibleAPIVersions {
		// Header without tagged fields, two empty strings, and body without tagged fields.
		c.b = append(c.b, 0, 1, 1, 0)
	}
}

// flexibleAPIVersions is the first version of ApiVersions with the flexible
// encoding. Its response header isn't flexible.
const flexibleAPIVersions = 3

// APIVersionsResponse has the requests that the broker supports.
type APIVersionsResponse struct {
	Error ErrorCode
	APIs  []APIVersions
}

// APIVersions is a range of versions of a kind of request.
type APIVersions struct {
	Key      APIKey
	Min, Max int16
}

func (r *APIVersionsResponse) fields(c *codec, version int16) {
	c.errorCode(&r.Error)
	if version >= flexibleAPIVersions {
		compactAPIVersions(c, &r.APIs)
	} else {
		array(c, &r.APIs, func(a *APIVersions) { a.fields(c) })
	}
	if version >= 1 {
		c.unusedInt32(0) // Throttle time.
	}
	if version >= flexibleAPIVersions {
		c.noTaggedFields()
	}
}

func (a *APIVersions) fields(c *codec) {
	c.int16((*int16)(&a.Key))
	c.int16(&a.Min)
	c.int16(&a.Max)
}

// compactAPIVersions passes an array in the flexible encoding, whose elements have
// tagged fields.
func compactAPIVersions(c *codec, v *[]APIVersions) {
	if c.encoding {
		c.b = binary.AppendUvarint(c.b, uint64(len(*v))+1)
	} else {
		lengthPlusOne, size := binary.Uvarint(c.b)
		if size <= 0 || lengthPlusOne == 0 || lengthPlusOne-1 > uint64(len(c.b)) {
			c.fail(errCut)
			return
		}
		c.take(size)
		*v = make([]APIVersions, lengthPlusOne-1)
	}
	for i := range *v {
		(*v)[i].fields(c)
		c.noTaggedFields()
	}
}

func (c *codec) noTaggedFields() { c.unusedInt8(0) }
