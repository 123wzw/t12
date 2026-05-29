const { v4: uuidv4 } = require("uuid");

const firmwares = new Map();

class Firmware {
  constructor({ id, version, model, fileName, fileSize, checksum, description }) {
    this.id = id || uuidv4();
    this.version = version;
    this.model = model;
    this.fileName = fileName;
    this.fileSize = fileSize;
    this.checksum = checksum || "";
    this.description = description || "";
    this.createdAt = new Date().toISOString();
  }

  static create(data) {
    const fw = new Firmware(data);
    firmwares.set(fw.id, fw);
    return fw;
  }

  static findById(id) {
    return firmwares.get(id) || null;
  }

  static findByVersion(version) {
    for (const [, fw] of firmwares) {
      if (fw.version === version) return fw;
    }
    return null;
  }

  static findAll(model) {
    const list = [];
    for (const [, fw] of firmwares) {
      if (!model || fw.model === model) {
        list.push(fw);
      }
    }
    return list;
  }

  static deleteById(id) {
    return firmwares.delete(id);
  }

  static getLatest(model) {
    let latest = null;
    for (const [, fw] of firmwares) {
      if (fw.model === model) {
        if (!latest || fw.version > latest.version) {
          latest = fw;
        }
      }
    }
    return latest;
  }
}

module.exports = Firmware;
