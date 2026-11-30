'use strict';

// LoyaltyWhatsappDeliveryStatus.test.js — verifica el esquema Sequelize
// (loyalty_whatsapp_delivery_status, estado de entrega real de WhatsApp Cloud API,
// correlacionado por wamid — ver loyalty-whatsapp-webhook.service.js). A diferencia de
// LoyaltySecurityEvent, esta tabla SÍ se actualiza (timestamps gestionados por Sequelize).
const LoyaltyWhatsappDeliveryStatus = require('./LoyaltyWhatsappDeliveryStatus');

describe('LoyaltyWhatsappDeliveryStatus — modelo Sequelize (loyalty_whatsapp_delivery_status)', () => {
  test('tableName/underscored, CON timestamps gestionados por Sequelize (a diferencia de LoyaltySecurityEvent)', () => {
    expect(LoyaltyWhatsappDeliveryStatus.getTableName()).toBe('loyalty_whatsapp_delivery_status');
    expect(LoyaltyWhatsappDeliveryStatus.options.underscored).toBe(true);
    expect(LoyaltyWhatsappDeliveryStatus.options.timestamps).not.toBe(false);
  });

  test('wamid: STRING(100) NOT NULL único', () => {
    const attr = LoyaltyWhatsappDeliveryStatus.getAttributes().wamid;
    expect(attr.type.options.length).toBe(100);
    expect(attr.allowNull).toBe(false);
    expect(attr.unique).toBe(true);
  });

  test('estado: STRING(20) NOT NULL', () => {
    const attr = LoyaltyWhatsappDeliveryStatus.getAttributes().estado;
    expect(attr.type.options.length).toBe(20);
    expect(attr.allowNull).toBe(false);
  });

  test('codigoError: STRING(20) nullable', () => {
    const attr = LoyaltyWhatsappDeliveryStatus.getAttributes().codigoError;
    expect(attr.type.options.length).toBe(20);
    expect(attr.allowNull).toBe(true);
  });

  test('telefono: STRING(15) nullable', () => {
    const attr = LoyaltyWhatsappDeliveryStatus.getAttributes().telefono;
    expect(attr.type.options.length).toBe(15);
    expect(attr.allowNull).toBe(true);
  });

  test('índice único por wamid', () => {
    const indices = LoyaltyWhatsappDeliveryStatus.options.indexes;
    const indice = indices.find((i) => i.name === 'loyalty_whatsapp_delivery_status_wamid');
    expect(indice).toBeDefined();
    expect(indice.unique).toBe(true);
  });
});
